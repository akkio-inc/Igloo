//===----------------------------------------------------------------------===//
// rb: scalar functions over bitmaps in BLOBs. Each returns NULL when an argument is NULL.
//===----------------------------------------------------------------------===//
#include "rb_portable.hpp"

#include <cstring>
#include <memory>

#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

namespace duckdb {
namespace rb {

Bitmap ReadBitmap(const string_t &blob) {
	const char *data = blob.GetData();
	const size_t size = blob.GetSize();
	CheckBitmapError(blob);
	// the portable format's size, read from its header and container headers: 0 if they do not fit
	const size_t expected = roaring_bitmap_portable_deserialize_size(data, size);
	if (expected == 0 || expected != size) {
		throw InvalidInputException("rb: invalid bitmap BLOB (%llu bytes, not a roaring bitmap in the portable format)",
		                            static_cast<unsigned long long>(size));
	}
	Bitmap bm(roaring_bitmap_portable_deserialize_safe(data, size));
	if (!bm) {
		throw InvalidInputException("rb: invalid bitmap BLOB (%llu bytes, could not be read)",
		                            static_cast<unsigned long long>(size));
	}
	const char *reason = nullptr;
	if (!roaring_bitmap_internal_validate(bm.get(), &reason)) {
		throw InvalidInputException("rb: invalid bitmap BLOB (%s)", reason ? reason : "inconsistent containers");
	}
	return bm;
}

string_t WriteBitmap(Vector &result, roaring_bitmap_t *bm) {
	roaring_bitmap_run_optimize(bm);
	const size_t size = roaring_bitmap_portable_size_in_bytes(bm);
	auto s = StringVector::EmptyString(result, size);
	roaring_bitmap_portable_serialize(bm, s.GetDataWriteable());
	s.Finalize();
	return s;
}

//===--------------------------------------------------------------------===//
// Memory: each expression charges the bitmaps it reads from its BLOBs to an account of its own (see rb_memory.hpp),
// which reserves them with DuckDB's buffer manager as they grow and fails the statement past rb_memory_budget, as an
// aggregate's states do. Cached copies are charged to the same account.
//===--------------------------------------------------------------------===//
struct ScalarData : public FunctionData {
	explicit ScalarData(Account *account) : account(account) {
	}
	AccountRef account;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<ScalarData>(*this);
	}
	bool Equals(const FunctionData &) const override {
		return true; // equal expressions may share one computation, and so one account
	}
};

static unique_ptr<FunctionData> BindCharged(ClientContext &context, ScalarFunction &, vector<unique_ptr<Expression>> &) {
	return make_uniq<ScalarData>(NewAccount(context));
}

static Account &AccountOf(ExpressionState &state) {
	return *state.expr.Cast<BoundFunctionExpression>().bind_info->Cast<ScalarData>().account;
}

//! Reads blob's bitmap with the allocations charged to account (the thread is in its scope), and reserves them.
static Bitmap ReadCharged(Account &account, const string_t &blob) {
	auto bm = ReadBitmap(blob);
	account.Sync();
	return bm;
}

static void Cardinality(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &account = AccountOf(state);
	AccountScope scope(&account);
	const char *last = nullptr;
	uint32_t size = 0;
	int64_t count = 0;
	UnaryExecutor::Execute<string_t, int64_t>(args.data[0], result, args.size(), [&](string_t blob) {
		if (!blob.IsInlined() && blob.GetData() == last && blob.GetSize() == size) {
			return count;
		}
		PortableView view(blob);
		ViewCharge charge(account, view.decoded_size);
		account.Sync();
		last = blob.IsInlined() ? nullptr : blob.GetData();
		size = blob.GetSize();
		count = static_cast<int64_t>(view.cardinality);
		return count;
	});
}

enum class SetOp { AND, OR, ANDNOT };

template <SetOp OP>
static void SetOperation(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &account = AccountOf(state);
	AccountScope scope(&account);
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t a, string_t b) {
		    auto x = ReadCharged(account, a);
		    auto y = ReadCharged(account, b);
		    Bitmap z(OP == SetOp::AND  ? roaring_bitmap_and(x.get(), y.get())
		             : OP == SetOp::OR ? roaring_bitmap_or(x.get(), y.get())
		                               : roaring_bitmap_andnot(x.get(), y.get()));
		    account.Sync();
		    return WriteBitmap(result, z.get());
	    });
}

//! Only owned, byte-verified BLOBs survive a chunk. DuckDB can reuse the very
//! same address for different data on its next call.
struct BitmapCache {
	static constexpr idx_t CAPACITY = 16;
	static constexpr idx_t MAX_BYTES = 4 << 20;

	struct Deleter {
		void operator()(char *ptr) const {
			Free(ptr);
		}
	};
	struct Entry {
		std::unique_ptr<char, Deleter> bytes;
		PortableView view;
		const char *alias = nullptr;
		idx_t size = 0;
		uint64_t stamp = 0, generation = 0, sample = 0;

		idx_t Charge() const {
			// The owned bytes have already been charged through Allocate.
			return view.decoded_size - (bytes ? size : 0);
		}
	};
	// The extra slot borrows a large input for this chunk only.
	Entry entries[CAPACITY + 1];
	idx_t hot = 0, held = 0;
	uint64_t clock = 0;

	void Begin() {
		for (auto &entry : entries) {
			entry.alias = nullptr;
		}
		entries[CAPACITY] = {};
	}
	void Evict(idx_t i) {
		held -= entries[i].size;
		entries[i] = {};
	}
	void DropCold() {
		for (idx_t i = 0; i < CAPACITY; ++i) {
			if (i != hot) {
				Evict(i);
			}
		}
	}
	Entry &Get(const string_t &blob) {
		const auto data = blob.GetData();
		const auto size = blob.GetSize();
		const auto alias = blob.IsInlined() ? nullptr : data;
		auto &last = entries[hot];
		++clock;
		if (alias && alias == last.alias && size == last.size) {
			last.stamp = clock;
			return last;
		}
		const auto sample = size >= 16 ? PortableView::Read64(data + size - 8) ^
		                                     PortableView::Read64(data + (size - 8) / 2)
		                               : 0;
		for (idx_t i = 0; i < CAPACITY; ++i) {
			auto &e = entries[i];
			if (e.bytes && e.size == size && e.sample == sample &&
			    ((alias && alias == e.alias) || !std::memcmp(data, e.bytes.get(), size))) {
				e.alias = alias;
				e.stamp = clock;
				hot = i;
				return e;
			}
		}
		PortableView view(blob);
		if (size > MAX_BYTES) {
			hot = CAPACITY;
		} else {
			do {
				hot = CAPACITY;
				for (idx_t i = 0; i < CAPACITY; ++i) {
					if (!entries[i].bytes && held + size > MAX_BYTES) {
						continue;
					}
					if (hot == CAPACITY || entries[i].stamp < entries[hot].stamp) {
						hot = i;
					}
				}
				Evict(hot);
			} while (held + size > MAX_BYTES);
			auto copy = static_cast<char *>(Allocate(size));
			if (!copy) {
				throw OutOfMemoryException("rb: could not cache a bitmap");
			}
			entries[hot].bytes.reset(copy);
			std::memcpy(copy, data, size);
			view.base = copy;
			held += size;
		}
		auto &entry = entries[hot];
		entry.alias = alias;
		entry.view = view;
		entry.size = size;
		entry.stamp = entry.generation = clock;
		entry.sample = sample;
		return entry;
	}
};

struct BitmapState : FunctionLocalState {
	BitmapCache left, right;
	struct Intersection {
		uint64_t x = 0, y = 0, count = 0;
	};
	Intersection counts[BitmapCache::CAPACITY + 1][BitmapCache::CAPACITY + 1];

	void Sync(Account &account) {
		try {
			account.Sync();
		} catch (OutOfMemoryException &) {
			// An optional cached input must not crowd out the current row.
			left.DropCold();
			right.DropCold();
			account.Sync();
		}
	}
};

static unique_ptr<FunctionLocalState> InitBitmaps(ExpressionState &, const BoundFunctionExpression &, FunctionData *) {
	return make_uniq<BitmapState>();
}

template <SetOp OP>
static void SetCardinality(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &account = AccountOf(state);
	AccountScope scope(&account);
	auto &local = ExecuteFunctionState::GetFunctionState(state)->Cast<BitmapState>();
	local.left.Begin();
	local.right.Begin();
	BinaryExecutor::Execute<string_t, string_t, int64_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t a, string_t b) {
		    auto &x = local.left.Get(a);
		    auto &y = local.right.Get(b);
		    ViewCharge charge(account, x.Charge() + y.Charge());
		    local.Sync(account);
		    auto &pair = local.counts[local.left.hot][local.right.hot];
		    if (pair.x != x.generation || pair.y != y.generation) {
			    pair = {x.generation, y.generation, x.view.Intersection(y.view)};
		    }
		    if constexpr (OP == SetOp::AND) {
			    return pair.count;
		    } else if constexpr (OP == SetOp::OR) {
			    return x.view.cardinality + y.view.cardinality - pair.count;
		    } else {
			    return x.view.cardinality - pair.count;
		    }
	    });
}

static void Contains(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &account = AccountOf(state);
	AccountScope scope(&account);
	auto &local = ExecuteFunctionState::GetFunctionState(state)->Cast<BitmapState>();
	local.left.Begin();
	BinaryExecutor::Execute<string_t, uint32_t, bool>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t blob, uint32_t id) {
		    auto &entry = local.left.Get(blob);
		    ViewCharge charge(account, entry.Charge());
		    local.Sync(account);
		    return entry.view.Contains(id);
	    });
}

//! rb_contains with a constant bitmap: one known when the statement is bound, such as a literal or a variable
//! (getvariable, which DuckDB binds to the variable's value). It is read once, at bind, and the argument goes:
//! otherwise every chunk gets its own copy of the BLOB, which DuckDB makes before the function sees it, and a
//! cohort's bitmap of tens of megabytes copied for each of millions of chunks costs far more than the scan.
//! A subquery's bitmap is not known at bind; a cross product hands each chunk a copy of it too, which is why
//! Igloo hands its own statements' bitmaps over in variables (see reportindex.go).
struct FixedBitmap : public ScalarData {
	explicit FixedBitmap(Account *account) : ScalarData(account) {
	}
	std::shared_ptr<roaring_bitmap_t> bm;
	std::shared_ptr<string> blob;
	bool dense = false;

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FixedBitmap>(*this);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<FixedBitmap>();
		return blob == other.blob || *blob == *other.blob;
	}
};

static void ContainsFixed(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &fixed = state.expr.Cast<BoundFunctionExpression>().bind_info->Cast<FixedBitmap>();
	const roaring_bitmap_t *bm = fixed.bm.get();
	auto &input = args.data[0];
	if (input.GetVectorType() == VectorType::FLAT_VECTOR && FlatVector::Validity(input).AllValid()) {
		result.SetVectorType(VectorType::FLAT_VECTOR);
		auto ids = FlatVector::GetData<uint32_t>(input);
		auto out = FlatVector::GetData<bool>(result);
		const auto &containers = bm->high_low_container;
		if (fixed.dense) {
			const auto base = containers.keys[0];
			for (idx_t i = 0; i < args.size(); ++i) {
				auto index = (ids[i] >> 16) - base;
				out[i] = index < static_cast<uint32_t>(containers.size) &&
				         roaring::internal::bitset_container_contains(
				             static_cast<const roaring::internal::bitset_container_t *>(containers.containers[index]),
				             static_cast<uint16_t>(ids[i]));
			}
		} else {
			roaring_bulk_context_t context {};
			for (idx_t i = 0; i < args.size(); ++i) {
				out[i] = roaring_bitmap_contains_bulk(bm, &context, ids[i]);
			}
		}
		return;
	}
	UnaryExecutor::Execute<uint32_t, bool>(input, result, args.size(),
	                                       [&](uint32_t id) { return roaring_bitmap_contains(bm, id); });
}

static unique_ptr<FunctionData> BindContains(ClientContext &context, ScalarFunction &bound_function,
                                             vector<unique_ptr<Expression>> &arguments) {
	if (!arguments[0]->IsFoldable()) {
		return BindCharged(context, bound_function, arguments);
	}
	Value value = ExpressionExecutor::EvaluateScalar(context, *arguments[0]);
	if (value.IsNull()) {
		return BindCharged(context, bound_function, arguments); // NULL for every row, as without a constant
	}
	auto fixed = make_uniq<FixedBitmap>(NewAccount(context));
	fixed->blob = std::make_shared<string>(StringValue::Get(value));
	{
		AccountScope scope(fixed->account.get());
		fixed->bm = ReadCharged(*fixed->account, string_t(fixed->blob->data(), static_cast<uint32_t>(fixed->blob->size())));
	}
	const auto &containers = fixed->bm->high_low_container;
	fixed->dense = containers.size > 0;
	for (int32_t i = 0; i < containers.size; ++i) {
		if (containers.typecodes[i] != BITSET_CONTAINER_TYPE || containers.keys[i] != containers.keys[0] + i) {
			fixed->dense = false;
			break;
		}
	}
	bound_function.SetInitStateCallback(nullptr);
	Function::EraseArgument(bound_function, arguments, 0);
	bound_function.SetFunctionCallback(ContainsFixed);
	return std::move(fixed);
}

static void ToList(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &account = AccountOf(state);
	AccountScope scope(&account);
	const idx_t count = args.size();
	UnifiedVectorFormat input;
	args.data[0].ToUnifiedFormat(count, input);
	auto blobs = UnifiedVectorFormat::GetData<string_t>(input);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto entries = FlatVector::GetData<list_entry_t>(result);
	auto &validity = FlatVector::Validity(result);
	idx_t offset = ListVector::GetListSize(result);
	for (idx_t i = 0; i < count; i++) {
		auto idx = input.sel->get_index(i);
		if (!input.validity.RowIsValid(idx)) {
			validity.SetInvalid(i);
			entries[i] = list_entry_t(offset, 0);
			continue;
		}
		auto bm = ReadCharged(account, blobs[idx]);
		const idx_t n = roaring_bitmap_get_cardinality(bm.get());
		ListVector::Reserve(result, offset + n);
		auto &child = ListVector::GetEntry(result);
		roaring_bitmap_to_uint32_array(bm.get(), FlatVector::GetData<uint32_t>(child) + offset);
		entries[i] = list_entry_t(offset, n);
		offset += n;
		ListVector::SetListSize(result, offset);
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

void RegisterScalars(ExtensionLoader &loader) {
	const auto blob = LogicalType::BLOB;
	const auto bigint = LogicalType::BIGINT;
	loader.RegisterFunction(ScalarFunction("rb_cardinality", {blob}, bigint, Cardinality, BindCharged));
	loader.RegisterFunction(ScalarFunction("rb_and", {blob, blob}, blob, SetOperation<SetOp::AND>, BindCharged));
	loader.RegisterFunction(ScalarFunction("rb_or", {blob, blob}, blob, SetOperation<SetOp::OR>, BindCharged));
	loader.RegisterFunction(ScalarFunction("rb_andnot", {blob, blob}, blob, SetOperation<SetOp::ANDNOT>, BindCharged));
	auto cached = [&](ScalarFunction function) {
		function.SetInitStateCallback(InitBitmaps);
		loader.RegisterFunction(function);
	};
	cached(ScalarFunction("rb_and_cardinality", {blob, blob}, bigint, SetCardinality<SetOp::AND>, BindCharged));
	cached(ScalarFunction("rb_or_cardinality", {blob, blob}, bigint, SetCardinality<SetOp::OR>, BindCharged));
	cached(ScalarFunction("rb_andnot_cardinality", {blob, blob}, bigint, SetCardinality<SetOp::ANDNOT>, BindCharged));
	cached(ScalarFunction("rb_contains", {blob, LogicalType::UINTEGER}, LogicalType::BOOLEAN, Contains, BindContains));
	loader.RegisterFunction(
	    ScalarFunction("rb_to_list", {blob}, LogicalType::LIST(LogicalType::UINTEGER), ToList, BindCharged));
}

} // namespace rb
} // namespace duckdb
