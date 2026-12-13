//===----------------------------------------------------------------------===//
// rb: aggregates into roaring bitmaps.
//
//   rb_agg(UINTEGER) -> BLOB                  the set of non-NULL ids; empty input gives an empty bitmap
//   rb_or_agg(BLOB) -> BLOB                   the union of non-NULL bitmaps; empty input gives an empty bitmap
//   rb_count_distinct(UINTEGER) -> BIGINT     COUNT(DISTINCT id)
//   rb_count_distinct(UINTEGER, k) -> BIGINT  COUNT(DISTINCT id, k) for k a DATE or an integer (either order;
//                                             (UINTEGER, UINTEGER) takes the first as the id): rows with a NULL
//                                             are skipped, as COUNT(DISTINCT a, b) does, and one bitmap of ids is
//                                             kept for each k, so k should have few values (dates, codes)
//
// Ids stay inline for small groups. Sparse groups compact a geometrically growing
// buffer by high 16 bits. Dense groups insert batches into the same bitmap.
//===----------------------------------------------------------------------===//
#include "rb_portable.hpp"

#include "duckdb/common/types/hash.hpp"
#include "duckdb/function/aggregate_function.hpp"
#include "duckdb/main/config.hpp"

#include <algorithm>
#include <cstring>
#include <new>

namespace duckdb {
namespace rb {

//===--------------------------------------------------------------------===//
// Memory: each aggregate charges its bitmaps to an account (see rb_memory.hpp)
//===--------------------------------------------------------------------===//
struct RbBindData : public FunctionData {
	explicit RbBindData(Account *account) : account(account) {
	}
	AccountRef account;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<RbBindData>(*this);
	}
	bool Equals(const FunctionData &) const override {
		return true; // equal aggregates may share one computation, and so one account
	}
};

static unique_ptr<FunctionData> RbBind(ClientContext &context, AggregateFunction &, vector<unique_ptr<Expression>> &) {
	return make_uniq<RbBindData>(NewAccount(context));
}

static Account *AccountOf(AggregateInputData &aggr) {
	return aggr.bind_data ? aggr.bind_data->Cast<RbBindData>().account.get() : nullptr;
}

//! Charges this thread's allocations to the aggregate's account, and reserves what they grew to on the way out.
class Charged {
public:
	explicit Charged(AggregateInputData &aggr) : account(AccountOf(aggr)), scope(account) {
	}
	void Sync() {
		if (account) {
			account->Sync();
		}
	}

private:
	Account *account;
	AccountScope scope;
};

//===--------------------------------------------------------------------===//
// One set of ids
//===--------------------------------------------------------------------===//

static constexpr uint32_t FLUSH_AT = 1024;

//! Partition by container, then deduplicate the low halves within each bucket.
//! The offsets become end positions as we scatter. The original buffer is free
//! for the compacted ids as soon as all the low halves have been copied.
static uint32_t Compact(uint32_t *ids, uint32_t n, Charged &charged) {
	if (n < 16384 || std::is_sorted(ids, ids + n)) {
		if (n < 16384) {
			std::sort(ids, ids + n);
		}
		return static_cast<uint32_t>(std::unique(ids, ids + n) - ids);
	}
	constexpr uint32_t buckets = 1 << 16;
	std::unique_ptr<void, decltype(&Free)> scratch(
	    Allocate(buckets * sizeof(uint32_t) + n * sizeof(uint16_t)), Free);
	if (!scratch) {
		throw OutOfMemoryException("rb: could not partition %u ids", n);
	}
	charged.Sync();
	auto ends = static_cast<uint32_t *>(scratch.get());
	auto lows = reinterpret_cast<uint16_t *>(ends + buckets);
	std::memset(ends, 0, buckets * sizeof(uint32_t));
	for (uint32_t i = 0; i < n; ++i) {
		++ends[ids[i] >> 16];
	}
	uint32_t offset = 0;
	for (uint32_t k = 0; k < buckets; ++k) {
		const auto count = ends[k];
		ends[k] = offset;
		offset += count;
	}
	for (uint32_t i = 0; i < n; ++i) {
		lows[ends[ids[i] >> 16]++] = static_cast<uint16_t>(ids[i]);
	}
	uint32_t start = 0, written = 0;
	for (uint32_t k = 0; k < buckets; ++k) {
		const auto end = ends[k];
		if (end == start) {
			continue;
		}
		const uint32_t high = k << 16;
		if (end - start < 768) {
			auto first = lows + start;
			std::sort(first, lows + end);
			auto last = std::unique(first, lows + end);
			while (first != last) {
				ids[written++] = high | *first++;
			}
		} else {
			uint64_t bits[1024] {};
			for (uint32_t i = start; i < end; ++i) {
				bits[lows[i] >> 6] |= uint64_t(1) << (lows[i] & 63);
			}
			for (uint32_t i = 0; i < 1024; ++i) {
				for (auto word = bits[i]; word; word &= word - 1) {
					ids[written++] = high | (i << 6) | __builtin_ctzll(word);
				}
			}
		}
		start = end;
	}
	return written;
}

//! Build each container once, with room for exactly its distinct ids.
static Bitmap MakeBitmap(const uint32_t *ids, uint32_t n) {
	using namespace roaring::internal;
	uint32_t keys = n ? 1 : 0;
	for (uint32_t i = 1; i < n; ++i) {
		keys += (ids[i] >> 16) != (ids[i - 1] >> 16);
	}
	Bitmap result(roaring_bitmap_create_with_capacity(keys));
	if (!result) {
		throw OutOfMemoryException("rb: could not create a bitmap");
	}
	for (uint32_t i = 0; i < n;) {
		const auto key = ids[i] >> 16;
		uint32_t end = i + 1;
		while (end < n && ids[end] >> 16 == key) {
			++end;
		}
		if (end - i <= DEFAULT_MAX_SIZE) {
			auto array = array_container_create_given_capacity(end - i);
			if (!array) {
				throw OutOfMemoryException("rb: could not allocate an array container");
			}
			array->cardinality = end - i;
			for (uint32_t j = i; j < end; ++j) {
				array->array[j - i] = static_cast<uint16_t>(ids[j]);
			}
			ra_append(&result->high_low_container, key, array, ARRAY_CONTAINER_TYPE);
		} else {
			auto bits = bitset_container_create();
			if (!bits) {
				throw OutOfMemoryException("rb: could not allocate a bitset container");
			}
			bits->cardinality = end - i;
			for (uint32_t j = i; j < end; ++j) {
				const auto low = static_cast<uint16_t>(ids[j]);
				bits->words[low >> 6] |= uint64_t(1) << (low & 63);
			}
			ra_append(&result->high_low_container, key, bits, BITSET_CONTAINER_TYPE);
		}
		i = end;
	}
	return result;
}

struct IdState {
	static constexpr uint32_t INLINE = 4;

	roaring_bitmap_t *bm;
	uint32_t *heap;
	uint32_t n;
	uint32_t cap;
	uint32_t inline_ids[INLINE];

	uint32_t *Buffer() {
		return heap ? heap : inline_ids;
	}
	bool Empty() const {
		return !bm && !n;
	}
	uint32_t Capacity() const {
		return heap ? cap : INLINE;
	}
	void Flush() {
		if (n) {
			roaring_bitmap_add_many(bm, n, Buffer());
			n = 0;
		}
	}
	void Promote(Charged &charged) {
		bm = MakeBitmap(Buffer(), n).release();
		n = 0;
		// The bitmap replaces the sparse set. Keep only small batch buffers.
		if (cap > FLUSH_AT) {
			charged.Sync();
			Free(heap);
			heap = nullptr;
			cap = 0;
		}
	}
	void MakeRoom(Charged &charged) {
		if (bm) {
			Flush();
			return;
		}
		if (n >= FLUSH_AT) {
			n = Compact(heap, n, charged);
			// Even a full uint32 domain fits in 65,536 containers, so
			// promote by the time we have 2^21 distinct ids.
			if (n >= FLUSH_AT && n >= 32 * ((heap[n - 1] >> 16) - (heap[0] >> 16) + 1)) {
				Promote(charged);
				return;
			}
			if (n <= cap - cap / 4) {
				return;
			}
		}
		const uint32_t next = heap ? cap * 2 : 16;
		auto grown = static_cast<uint32_t *>(Reallocate(heap, next * sizeof(uint32_t)));
		if (!grown) {
			throw OutOfMemoryException("rb: could not grow a buffer of %u ids", next);
		}
		if (!heap) {
			std::memcpy(grown, inline_ids, n * sizeof(uint32_t));
		}
		heap = grown;
		cap = next;
	}
	void Add(uint32_t id, Charged &charged) {
		if (n == Capacity()) {
			MakeRoom(charged);
		}
		Buffer()[n++] = id;
	}
	void AddBatch(const uint32_t *ids, idx_t count, Charged &charged) {
		while (count) {
			if (bm) {
				roaring_bitmap_add_many(bm, count, ids);
				return;
			}
			if (n == Capacity()) {
				MakeRoom(charged);
				continue;
			}
			const auto take = MinValue<idx_t>(Capacity() - n, count);
			std::memcpy(Buffer() + n, ids, take * sizeof(uint32_t));
			n += take;
			ids += take;
			count -= take;
		}
	}
	void Combine(IdState &other, bool destructive, Charged &charged) {
		if (this == &other) {
			return;
		}
		if (destructive && !bm && (other.bm || other.n > n)) {
			std::swap(*this, other);
		}
		if (other.bm) {
			if (bm) {
				roaring_bitmap_or_inplace(bm, other.bm);
			} else {
				bm = roaring_bitmap_copy(other.bm);
			}
		}
		AddBatch(other.Buffer(), other.n, charged);
		if (destructive) {
			other.Destroy();
		}
	}
	void Destroy() {
		if (bm) {
			roaring_bitmap_free(bm);
		}
		Free(heap);
		*this = {};
	}
	roaring_bitmap_t *Finish(Charged &charged) {
		if (bm) {
			Flush();
		} else {
			n = Compact(Buffer(), n, charged);
			Promote(charged);
		}
		return bm;
	}
	int64_t Count(Charged &charged) {
		if (bm) {
			Flush();
			return static_cast<int64_t>(roaring_bitmap_get_cardinality(bm));
		}
		n = Compact(Buffer(), n, charged);
		return n;
	}
};

//! A lazy union can have unknown bitset cardinalities. Repair once before
//! reading or serializing the result, even if the group spans many chunks.
struct OrState {
	roaring_bitmap_t *bm;
	bool lazy;

	void Add(const string_t &blob, Account *account) {
		if (bm && account && bm->high_low_container.size && bm->high_low_container.typecodes[0] == BITSET_CONTAINER_TYPE) {
			PortableView view(blob);
			if (view.OrIntoBitsets(*bm)) {
				ViewCharge charge(*account, view.decoded_size);
				account->Sync();
				lazy = true;
				return;
			}
		}
		auto input = ReadBitmap(blob);
		if (account) {
			account->Sync();
		}
		if (!bm) {
			bm = input.release();
		} else {
			roaring_bitmap_lazy_or_inplace(bm, input.get(), false);
			lazy = true;
		}
	}
	void Repair() {
		if (lazy) {
			roaring_bitmap_repair_after_lazy(bm);
			lazy = false;
		}
	}
	void Combine(OrState &other, bool destructive, Charged &) {
		if (this == &other || !other.bm) {
			return;
		}
		if (destructive && !bm) {
			std::swap(*this, other);
			return;
		}
		other.Repair();
		if (!bm) {
			bm = roaring_bitmap_copy(other.bm);
		} else {
			roaring_bitmap_lazy_or_inplace(bm, other.bm, false);
			lazy = true;
		}
	}
	roaring_bitmap_t *Finish(Charged &) {
		Repair();
		if (!bm) {
			bm = roaring_bitmap_create();
		}
		return bm;
	}
	void Destroy() {
		if (bm) {
			roaring_bitmap_free(bm);
		}
		*this = {};
	}
};

//===--------------------------------------------------------------------===//
// One set of ids per key. The open-addressed table stores small sets inline.
//===--------------------------------------------------------------------===//
struct PairState {
	struct Slot {
		int64_t key;
		IdState ids;
	};
	Slot *slots;
	idx_t size;
	idx_t capacity;

	static Slot &Find(Slot *table, idx_t cap, int64_t key) {
		auto i = Hash(key) & (cap - 1);
		while (!table[i].ids.Empty() && table[i].key != key) {
			i = (i + 1) & (cap - 1);
		}
		return table[i];
	}
	void Grow() {
		const auto next = capacity ? capacity * 2 : 4;
		auto memory = Allocate(next * sizeof(Slot));
		if (!memory) {
			throw OutOfMemoryException("rb: could not grow the pair table");
		}
		auto table = new (memory) Slot[next] {};
		for (idx_t i = 0; i < capacity; ++i) {
			if (!slots[i].ids.Empty()) {
				Find(table, next, slots[i].key) = slots[i];
			}
		}
		Free(slots);
		slots = table;
		capacity = next;
	}
	IdState &Get(int64_t key) {
		if (!capacity || size * 4 >= capacity * 3) {
			Grow();
		}
		auto &slot = Find(slots, capacity, key);
		if (slot.ids.Empty()) {
			slot.key = key;
			++size;
		}
		return slot.ids;
	}
	void Combine(PairState &other, bool destructive, Charged &charged) {
		if (this == &other) {
			return;
		}
		if (destructive && size < other.size) {
			std::swap(*this, other);
		}
		for (idx_t i = 0; i < other.capacity; ++i) {
			auto &slot = other.slots[i];
			if (!slot.ids.Empty()) {
				Get(slot.key).Combine(slot.ids, destructive, charged);
			}
		}
		if (destructive) {
			other.Destroy();
		}
	}
	int64_t Count(Charged &charged) {
		int64_t result = 0;
		for (idx_t i = 0; i < capacity; ++i) {
			if (!slots[i].ids.Empty()) {
				result += slots[i].ids.Count(charged);
			}
		}
		return result;
	}
	void Destroy() {
		for (idx_t i = 0; i < capacity; ++i) {
			slots[i].ids.Destroy();
		}
		Free(slots);
		*this = {};
	}
};

//===--------------------------------------------------------------------===//
// Callbacks
//===--------------------------------------------------------------------===//
template <class STATE>
static idx_t StateSize(const AggregateFunction &) {
	return sizeof(STATE);
}

template <class STATE>
static void StateInit(const AggregateFunction &, data_ptr_t state) {
	std::memset(state, 0, sizeof(STATE));
}

template <class STATE>
static void StateDestroy(Vector &states, AggregateInputData &, idx_t count) {
	auto sdata = FlatVector::GetData<STATE *>(states);
	for (idx_t i = 0; i < count; i++) {
		sdata[i]->Destroy();
	}
}

static void IdUpdate(Vector inputs[], AggregateInputData &aggr, idx_t, Vector &states, idx_t count) {
	Charged charged(aggr);
	if (inputs[0].GetVectorType() == VectorType::FLAT_VECTOR && FlatVector::Validity(inputs[0]).AllValid() &&
	    states.GetVectorType() == VectorType::FLAT_VECTOR) {
		auto ids = FlatVector::GetData<uint32_t>(inputs[0]);
		auto groups = FlatVector::GetData<IdState *>(states);
		for (idx_t i = 0; i < count; ++i) {
			groups[i]->Add(ids[i], charged);
		}
	} else {
		UnifiedVectorFormat idata, sdata;
		inputs[0].ToUnifiedFormat(count, idata);
		states.ToUnifiedFormat(count, sdata);
		auto ids = UnifiedVectorFormat::GetData<uint32_t>(idata);
		auto sts = UnifiedVectorFormat::GetData<IdState *>(sdata);
		for (idx_t i = 0; i < count; i++) {
			auto ii = idata.sel->get_index(i);
			if (idata.validity.RowIsValid(ii)) {
				sts[sdata.sel->get_index(i)]->Add(ids[ii], charged);
			}
		}
	}
	charged.Sync();
}

static void IdSimpleUpdate(Vector inputs[], AggregateInputData &aggr, idx_t n, data_ptr_t state, idx_t count) {
	if (inputs[0].GetVectorType() == VectorType::FLAT_VECTOR && FlatVector::Validity(inputs[0]).AllValid()) {
		Charged charged(aggr);
		reinterpret_cast<IdState *>(state)->AddBatch(FlatVector::GetData<uint32_t>(inputs[0]), count, charged);
		charged.Sync();
		return;
	}
	Vector states(Value::POINTER(CastPointerToValue(state)));
	IdUpdate(inputs, aggr, n, states, count);
}

static void OrUpdate(Vector inputs[], AggregateInputData &aggr, idx_t, Vector &states, idx_t count) {
	Charged charged(aggr);
	UnifiedVectorFormat idata, sdata;
	inputs[0].ToUnifiedFormat(count, idata);
	states.ToUnifiedFormat(count, sdata);
	auto blobs = UnifiedVectorFormat::GetData<string_t>(idata);
	auto sts = UnifiedVectorFormat::GetData<OrState *>(sdata);
	auto account = AccountOf(aggr);
	for (idx_t i = 0; i < count; i++) {
		auto ii = idata.sel->get_index(i);
		if (idata.validity.RowIsValid(ii)) {
			sts[sdata.sel->get_index(i)]->Add(blobs[ii], account);
		}
	}
	charged.Sync();
}

static void OrSimpleUpdate(Vector inputs[], AggregateInputData &aggr, idx_t n, data_ptr_t state, idx_t count) {
	Vector states(Value::POINTER(CastPointerToValue(state)));
	OrUpdate(inputs, aggr, n, states, count);
}

template <class STATE>
static void Combine(Vector &source, Vector &target, AggregateInputData &aggr, idx_t count) {
	Charged charged(aggr);
	const bool destructive = aggr.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE;
	if (source.GetVectorType() == VectorType::FLAT_VECTOR && target.GetVectorType() == VectorType::FLAT_VECTOR) {
		auto src = FlatVector::GetData<STATE *>(source);
		auto tgt = FlatVector::GetData<STATE *>(target);
		for (idx_t i = 0; i < count; ++i) {
			tgt[i]->Combine(*src[i], destructive, charged);
		}
	} else {
		UnifiedVectorFormat sdata, tdata;
		source.ToUnifiedFormat(count, sdata);
		target.ToUnifiedFormat(count, tdata);
		auto src = UnifiedVectorFormat::GetData<STATE *>(sdata);
		auto tgt = UnifiedVectorFormat::GetData<STATE *>(tdata);
		for (idx_t i = 0; i < count; ++i) {
			// A selection can reference a source state more than once.
			tgt[tdata.sel->get_index(i)]->Combine(*src[sdata.sel->get_index(i)], false, charged);
		}
	}
	charged.Sync();
}

template <class K>
static inline int64_t KeyValue(K k) {
	return static_cast<int64_t>(k);
}

template <>
inline int64_t KeyValue(date_t k) {
	return static_cast<int64_t>(k.days);
}

template <class HI, class LO, bool ID_FIRST>
static void PairUpdate(Vector inputs[], AggregateInputData &aggr, idx_t, Vector &states, idx_t count) {
	Charged charged(aggr);
	UnifiedVectorFormat adata, bdata, sdata;
	inputs[0].ToUnifiedFormat(count, adata);
	inputs[1].ToUnifiedFormat(count, bdata);
	states.ToUnifiedFormat(count, sdata);
	auto as = UnifiedVectorFormat::GetData<HI>(adata);
	auto bs = UnifiedVectorFormat::GetData<LO>(bdata);
	auto sts = UnifiedVectorFormat::GetData<PairState *>(sdata);
	for (idx_t i = 0; i < count; i++) {
		auto ai = adata.sel->get_index(i);
		auto bi = bdata.sel->get_index(i);
		if (!adata.validity.RowIsValid(ai) || !bdata.validity.RowIsValid(bi)) {
			continue;
		}
		auto &st = *sts[sdata.sel->get_index(i)];
		if constexpr (ID_FIRST) {
			st.Get(KeyValue(bs[bi])).Add(static_cast<uint32_t>(as[ai]), charged);
		} else {
			st.Get(KeyValue(as[ai])).Add(static_cast<uint32_t>(bs[bi]), charged);
		}
	}
	charged.Sync();
}

template <class HI, class LO, bool ID_FIRST>
static void PairSimpleUpdate(Vector inputs[], AggregateInputData &aggr, idx_t n, data_ptr_t state, idx_t count) {
	Vector states(Value::POINTER(CastPointerToValue(state)));
	PairUpdate<HI, LO, ID_FIRST>(inputs, aggr, n, states, count);
}

// Finalize: DuckDB passes a constant state vector for an ungrouped aggregate, a flat one otherwise.
template <class STATE, class T, class FUN>
static void FinalizeEach(Vector &states, Vector &result, idx_t count, idx_t offset, FUN fun) {
	if (states.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
		ConstantVector::GetData<T>(result)[0] = fun(**ConstantVector::GetData<STATE *>(states), result);
		return;
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto sdata = FlatVector::GetData<STATE *>(states);
	auto rdata = FlatVector::GetData<T>(result);
	for (idx_t i = 0; i < count; i++) {
		rdata[i + offset] = fun(*sdata[i], result);
	}
}

static void IdFinalizeCount(Vector &states, AggregateInputData &aggr, Vector &result, idx_t count, idx_t offset) {
	Charged charged(aggr);
	FinalizeEach<IdState, int64_t>(states, result, count, offset, [&](IdState &st, Vector &) { return st.Count(charged); });
	charged.Sync();
}

template <class STATE>
static void IdFinalizeBlob(Vector &states, AggregateInputData &aggr, Vector &result, idx_t count, idx_t offset) {
	Charged charged(aggr);
	FinalizeEach<STATE, string_t>(states, result, count, offset,
	                                [&](STATE &st, Vector &res) { return WriteBitmap(res, st.Finish(charged)); });
	charged.Sync();
}

static void PairFinalizeCount(Vector &states, AggregateInputData &aggr, Vector &result, idx_t count, idx_t offset) {
	Charged charged(aggr);
	FinalizeEach<PairState, int64_t>(states, result, count, offset,
	                                 [&](PairState &st, Vector &) { return st.Count(charged); });
	charged.Sync();
}

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//
static AggregateFunction Unordered(AggregateFunction f) {
	f.order_dependent = AggregateOrderDependent::NOT_ORDER_DEPENDENT;
	f.distinct_dependent = AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT;
	return f;
}

template <class STATE = IdState>
static AggregateFunction IdAggregate(const LogicalType &input, const LogicalType &ret, aggregate_update_t update,
                                     aggregate_simple_update_t simple, aggregate_finalize_t finalize) {
	// SPECIAL_HANDLING: NULL inputs reach the update, which skips them; an empty group still finalizes
	return Unordered(AggregateFunction({input}, ret, StateSize<STATE>, StateInit<STATE>, update, Combine<STATE>,
	                                   finalize, FunctionNullHandling::SPECIAL_HANDLING, simple, RbBind,
	                                   StateDestroy<STATE>));
}

template <class K>
static void AddPairOverloads(AggregateFunctionSet &set, const LogicalType &key) {
	auto id = LogicalType::UINTEGER;
	set.AddFunction(Unordered(AggregateFunction({id, key}, LogicalType::BIGINT, StateSize<PairState>,
	                                            StateInit<PairState>, PairUpdate<uint32_t, K, true>, Combine<PairState>,
	                                            PairFinalizeCount, FunctionNullHandling::SPECIAL_HANDLING,
	                                            PairSimpleUpdate<uint32_t, K, true>, RbBind,
	                                            StateDestroy<PairState>)));
	if (key.id() == LogicalTypeId::UINTEGER) {
		return; // (UINTEGER, UINTEGER): the first is the id
	}
	set.AddFunction(Unordered(AggregateFunction({key, id}, LogicalType::BIGINT, StateSize<PairState>,
	                                            StateInit<PairState>, PairUpdate<K, uint32_t, false>, Combine<PairState>,
	                                            PairFinalizeCount, FunctionNullHandling::SPECIAL_HANDLING,
	                                            PairSimpleUpdate<K, uint32_t, false>, RbBind,
	                                            StateDestroy<PairState>)));
}

void RegisterAggregates(ExtensionLoader &loader) {
	AggregateFunctionSet agg("rb_agg");
	agg.AddFunction(
	    IdAggregate(LogicalType::UINTEGER, LogicalType::BLOB, IdUpdate, IdSimpleUpdate, IdFinalizeBlob<IdState>));
	loader.RegisterFunction(agg);

	AggregateFunctionSet oragg("rb_or_agg");
	oragg.AddFunction(IdAggregate<OrState>(LogicalType::BLOB, LogicalType::BLOB, OrUpdate, OrSimpleUpdate,
	                                      IdFinalizeBlob<OrState>));
	loader.RegisterFunction(oragg);

	AggregateFunctionSet count("rb_count_distinct");
	count.AddFunction(
	    IdAggregate(LogicalType::UINTEGER, LogicalType::BIGINT, IdUpdate, IdSimpleUpdate, IdFinalizeCount));
	AddPairOverloads<date_t>(count, LogicalType::DATE);
	AddPairOverloads<int8_t>(count, LogicalType::TINYINT);
	AddPairOverloads<int16_t>(count, LogicalType::SMALLINT);
	AddPairOverloads<int32_t>(count, LogicalType::INTEGER);
	AddPairOverloads<int64_t>(count, LogicalType::BIGINT);
	AddPairOverloads<uint8_t>(count, LogicalType::UTINYINT);
	AddPairOverloads<uint16_t>(count, LogicalType::USMALLINT);
	AddPairOverloads<uint32_t>(count, LogicalType::UINTEGER);
	loader.RegisterFunction(count);
}

} // namespace rb
} // namespace duckdb
