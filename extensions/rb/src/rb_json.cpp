//===----------------------------------------------------------------------===//
// rb: single-path JSON extraction with DuckDB's read and write semantics.
//
// DuckDB binds paths and renders values. The local state owns parsed documents
// across chunks. Only repeated documents get a private arena and key indexes.
//===----------------------------------------------------------------------===//
#include "rb_bitmap.hpp"

#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "json_executors.hpp"

#include <array>
#include <cstddef>
#include <cstring>
#include <string_view>

namespace duckdb {
namespace rb {

namespace {

using View = std::string_view;

static View KeyText(yyjson_val *key) {
	return {unsafe_yyjson_get_str(key), unsafe_yyjson_get_len(key)};
}

//! The table borrows keys from the parse. Keep the first occurrence of a
//! duplicate key, just as yyjson_obj_getn does.
struct ObjectIndex {
	yyjson_val *object = nullptr;
	unique_ptr<yyjson_val *[]> keys;
	idx_t mask = 0;

	idx_t Find(View name) const {
		idx_t slot = Hash(name.data(), name.size()) & mask;
		while (keys[slot] && KeyText(keys[slot]) != name) {
			slot = (slot + 1) & mask;
		}
		return slot;
	}
	yyjson_val *Lookup(yyjson_val *obj, View name) {
		if (object != obj) {
			object = obj;
			keys.reset();
			return yyjson_obj_getn(obj, name.data(), name.size());
		}
		if (!keys) {
			idx_t capacity = 64;
			while (capacity < 2 * yyjson_obj_size(obj)) {
				capacity *= 2;
			}
			keys = make_uniq_array<yyjson_val *>(capacity);
			mask = capacity - 1;
			auto it = yyjson_obj_iter_with(obj);
			while (auto key = yyjson_obj_iter_next(&it)) {
				auto slot = Find(KeyText(key));
				if (!keys[slot]) {
					keys[slot] = key;
				}
			}
		}
		auto key = keys[Find(name)];
		return key ? yyjson_obj_iter_get_val(key) : nullptr;
	}
};

struct Document {
	yyjson_val *root;
	ObjectIndex *indexes;

	yyjson_val *Field(yyjson_val *obj, View name) const {
		if (!indexes || yyjson_obj_size(obj) < 24) {
			return yyjson_obj_getn(obj, name.data(), name.size());
		}
		// Keep the root and nested dictionaries independently indexed.
		auto slot = obj == root ? 0 : 1 + (Hash(uint64_t(reinterpret_cast<uintptr_t>(obj))) & 7);
		return indexes[slot].Lookup(obj, name);
	}

	//! Only plain object paths are handled here. An unsupported component
	//! delegates the entire path, even when a preceding key was missing:
	//! DuckDB must still report malformed paths and nonconstant wildcards.
	template <class FALLBACK>
	yyjson_val *Path(View path, FALLBACK fallback) const {
		if (path.size() < 3 || path[0] != '$' || path[1] != '.') {
			return fallback();
		}
		auto value = root;
		idx_t start = 2;
		for (;;) {
			if (start == path.size() || path[start] == '.' || path[start] == '*' || path[start] == '"') {
				return fallback();
			}
			idx_t end = start;
			while (end < path.size() && path[end] != '.') {
				if (path[end] == '[') {
					return fallback();
				}
				++end;
			}
			value = Field(value, path.substr(start, end - start));
			if (end == path.size()) {
				return value;
			}
			start = end + 1;
		}
	}
	yyjson_val *Get(const string_t &key, bool integral) const {
		const View path(key.GetData(), key.GetSize());
		auto fallback = [&]() { return JSONCommon::Get(root, key, integral); };
		if (integral || path.empty() || path[0] == '/') {
			return fallback();
		}
		if (path[0] == '$') {
			return Path(path, fallback);
		}
		// A bare string is one literal name, including any periods.
		if (path.find_first_of("\"\\") == View::npos) {
			return Field(root, path);
		}
		return fallback();
	}
};

struct CachedDocument {
	string bytes;
	unique_ptr<JSONAllocator> arena;
	yyjson_val *root = nullptr;
	ObjectIndex indexes[9];
	const char *alias = nullptr;
	hash_t hash = 0;
	uint64_t stamp = 0;
};

//! Uncached parses only live for one row. Reuse the same small buffer
//! instead of leaving a vector's worth of parse trees in the output arena.
struct ParseBuffer {
	alignas(std::max_align_t) char bytes[16384];
	size_t used = 0;
	yyjson_alc *overflow = nullptr;
	yyjson_alc allocator {Allocate, Resize, Release, this};

	static void *Allocate(void *context, size_t size) {
		auto &self = *static_cast<ParseBuffer *>(context);
		constexpr size_t align = alignof(std::max_align_t);
		const size_t pos = (self.used + align - 1) & ~(align - 1);
		if (size > sizeof(self.bytes) - pos) {
			return self.overflow->malloc(self.overflow->ctx, size);
		}
		self.used = pos + size;
		return self.bytes + pos;
	}
	static void *Resize(void *context, void *ptr, size_t old_size, size_t size) {
		auto &self = *static_cast<ParseBuffer *>(context);
		if (ptr && old_size <= self.used && ptr == self.bytes + self.used - old_size &&
		    size <= sizeof(self.bytes) - (self.used - old_size)) {
			self.used = self.used - old_size + size;
			return ptr;
		}
		auto next = Allocate(context, size);
		if (ptr && next) {
			std::memcpy(next, ptr, MinValue(old_size, size));
		}
		return next;
	}
	static void Release(void *, void *) {
		// Both arenas are reset as a whole.
	}
};

struct DocumentState : JSONFunctionLocalState {
	static constexpr idx_t CAPACITY = 16;
	static constexpr idx_t MAX_BYTES = 2 << 20;

	explicit DocumentState(ClientContext &context)
	    : JSONFunctionLocalState(context), allocator(BufferAllocator::Get(context)) {
	}
	Allocator &allocator;
	ParseBuffer scratch;
	CachedDocument entries[CAPACITY];
	CachedDocument *hot = nullptr;
	std::array<hash_t, 1024> seen {};
	idx_t held = 0;
	uint64_t clock = 0;
	idx_t misses = 0;
	const char *large_data = nullptr;
	idx_t large_size = 0;
	yyjson_val *large_root = nullptr;

	void Begin() {
		// A string address is an identity only within one input chunk.
		scratch.overflow = json_allocator->GetYYAlc();
		large_data = nullptr;
		for (auto &entry : entries) {
			entry.alias = nullptr;
		}
	}
	Document Use(CachedDocument &entry, const char *data) {
		entry.stamp = ++clock;
		entry.alias = data;
		hot = &entry;
		return {entry.root, entry.indexes};
	}
	Document Fresh(const string_t &input) {
		scratch.used = 0;
		return {JSONCommon::ReadDocument(input, JSONCommon::READ_FLAG, &scratch.allocator)->root, nullptr};
	}
	Document Read(const string_t &input) {
		if (input.IsInlined()) {
			return Fresh(input);
		}
		const auto data = input.GetData();
		const auto size = input.GetSize();
		if (size > MAX_BYTES) {
			// Keep the last oversized document only while this vector lives.
			if (!large_data || size != large_size || (data != large_data && std::memcmp(data, large_data, size))) {
				large_root = JSONCommon::ReadDocument(input, JSONCommon::READ_FLAG, json_allocator->GetYYAlc())->root;
				large_data = data;
				large_size = size;
			}
			return {large_root, nullptr};
		}
		if (hot && hot->alias == data && hot->bytes.size() == size) {
			return Use(*hot, data);
		}
		// After a run of unique small inputs, sample for reuse instead of
		// hashing every row. Large documents are always worth checking.
		if (size < 4096 && misses >= 32 && (++misses & 63)) {
			return Fresh(input);
		}
		auto hash = Hash(data, size);
		auto &tag = seen[hash % seen.size()];
		if (tag != hash) {
			tag = hash;
			++misses;
			return Fresh(input);
		}
		misses = 0;
		for (auto &entry : entries) {
			if (entry.root && entry.hash == hash && entry.bytes.size() == size &&
			    (data == entry.alias || !std::memcmp(data, entry.bytes.data(), size))) {
				return Use(entry, data);
			}
		}
		CachedDocument *slot = nullptr;
		do {
			slot = nullptr;
			for (auto &entry : entries) {
				if (!entry.root && held + size > MAX_BYTES) {
					continue;
				}
				if (!slot || entry.stamp < slot->stamp) {
					slot = &entry;
				}
			}
			held -= slot->bytes.size();
			*slot = {};
		} while (held + size > MAX_BYTES);
		slot->arena = make_uniq<JSONAllocator>(allocator);
		slot->root = JSONCommon::ReadDocument(input, JSONCommon::READ_FLAG, slot->arena->GetYYAlc())->root;
		slot->bytes.assign(data, size);
		slot->hash = hash;
		held += size;
		return Use(*slot, data);
	}
};

static unique_ptr<FunctionLocalState> InitDocuments(ExpressionState &state, const BoundFunctionExpression &,
                                                    FunctionData *) {
	return make_uniq<DocumentState>(state.GetContext());
}

using value_function_t = string_t (*)(yyjson_val *, yyjson_alc *, Vector &, ValidityMask &, idx_t);

// json_extract.cpp's ExtractFromVal and ExtractStringFromVal.
string_t ExtractFromVal(yyjson_val *val, yyjson_alc *alc, Vector &, ValidityMask &, idx_t) {
	return JSONCommon::WriteVal<yyjson_val>(val, alc);
}

string_t ExtractStringFromVal(yyjson_val *val, yyjson_alc *alc, Vector &result, ValidityMask &mask, idx_t idx) {
	switch (yyjson_get_tag(val)) {
	case YYJSON_TYPE_NULL | YYJSON_SUBTYPE_NONE:
		mask.SetInvalid(idx);
		return string_t {};
	case YYJSON_TYPE_STR | YYJSON_SUBTYPE_NOESC:
	case YYJSON_TYPE_STR | YYJSON_SUBTYPE_NONE: {
		// The document can be evicted before the end of the output chunk.
		string_t text(unsafe_yyjson_get_str(val), unsafe_yyjson_get_len(val));
		return text.IsInlined() ? text : StringVector::AddString(result, text);
	}
	default:
		return JSONCommon::WriteVal<yyjson_val>(val, alc);
	}
}

//! JSONExecutors::BinaryExecute<string_t> with a local document cache.
template <value_function_t fun>
void Extract(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	const auto &info = func_expr.bind_info->Cast<JSONReadFunctionData>();
	auto &local = ExecuteFunctionState::GetFunctionState(state)->Cast<DocumentState>();
	local.json_allocator->Reset();
	local.Begin();
	auto alc = local.json_allocator->GetYYAlc();

	auto &inputs = args.data[0];
	if (info.constant) {
		const char *ptr = info.ptr;
		const idx_t &len = info.len;
		if (info.path_type == JSONCommon::JSONPathType::REGULAR) {
			const View path(ptr, len);
			const bool object_path = len > 2 && path.substr(0, 2) == "$." && path.find('[') == View::npos;
			View field;
			if (len > 4 && path.substr(0, 3) == "$.\"" && path.back() == '"' &&
			    path.substr(3, len - 4).find_first_of("\"\\") == View::npos) {
				field = path.substr(3, len - 4);
			} else if (object_path && path.find_first_of(".\"", 2) == View::npos) {
				field = path.substr(2);
			}
			UnaryExecutor::ExecuteWithNulls<string_t, string_t>(
			    inputs, result, args.size(), [&](string_t input, ValidityMask &mask, idx_t idx) {
				    auto doc = local.Read(input);
				    auto fallback = [&]() { return JSONCommon::GetUnsafe(doc.root, ptr, len); };
				    auto val = !field.empty() ? doc.Field(doc.root, field)
				                              : object_path ? doc.Path(path, fallback) : fallback();
				    if (!val) {
					    mask.SetInvalid(idx);
					    return string_t {};
				    }
				    return fun(val, alc, result, mask, idx);
			    });
		} else {
			D_ASSERT(info.path_type == JSONCommon::JSONPathType::WILDCARD);
			vector<yyjson_val *> vals;
			UnaryExecutor::Execute<string_t, list_entry_t>(inputs, result, args.size(), [&](string_t input) {
				vals.clear();
				JSONCommon::GetWildcardPath(local.Read(input).root, ptr, len, vals);

				auto current_size = ListVector::GetListSize(result);
				auto new_size = current_size + vals.size();
				if (ListVector::GetListCapacity(result) < new_size) {
					ListVector::Reserve(result, new_size);
				}

				auto &child_entry = ListVector::GetEntry(result);
				auto child_vals = FlatVector::GetData<string_t>(child_entry);
				auto &child_validity = FlatVector::Validity(child_entry);
				for (idx_t i = 0; i < vals.size(); i++) {
					child_vals[current_size + i] = fun(vals[i], alc, child_entry, child_validity, current_size + i);
				}

				ListVector::SetListSize(result, new_size);
				return list_entry_t {current_size, vals.size()};
			});
		}
	} else {
		D_ASSERT(info.path_type == JSONCommon::JSONPathType::REGULAR);
		unique_ptr<Vector> casted_paths;
		if (args.data[1].GetType().id() == LogicalTypeId::VARCHAR) {
			casted_paths = make_uniq<Vector>(args.data[1]);
		} else {
			casted_paths = make_uniq<Vector>(LogicalTypeId::VARCHAR);
			VectorOperations::DefaultCast(args.data[1], *casted_paths, args.size(), true);
		}
		const bool integral = args.data[1].GetType().IsIntegral();
		BinaryExecutor::ExecuteWithNulls<string_t, string_t, string_t>(
		    inputs, *casted_paths, result, args.size(),
		    [&](string_t input, string_t path, ValidityMask &mask, idx_t idx) {
			    auto val = local.Read(input).Get(path, integral);
			    if (!val) {
				    mask.SetInvalid(idx);
				    return string_t {};
			    }
			    return fun(val, alc, result, mask, idx);
		    });
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}

	JSONAllocator::AddBuffer(info.path_type == JSONCommon::JSONPathType::WILDCARD ? ListVector::GetEntry(result)
	                                                                             : result,
	                         alc);
}

using raw_function_t = void (*)(DataChunk &, ExpressionState &, Vector &);

//! Has the overloads of name that take a document, VARCHAR or JSON, and one path, VARCHAR or BIGINT, run fast. A
//! database without the json extension has no such function, and is left as it is.
void Replace(ExtensionLoader &loader, const string &name, raw_function_t fast) {
	auto entry = loader.TryGetFunction(name);
	if (!entry || entry->type != CatalogType::SCALAR_FUNCTION_ENTRY) {
		return;
	}
	for (auto &function : entry->Cast<ScalarFunctionCatalogEntry>().functions.functions) {
		if (function.arguments.size() != 2 || function.arguments[0].id() != LogicalTypeId::VARCHAR ||
		    (function.arguments[1].id() != LogicalTypeId::VARCHAR && function.arguments[1].id() != LogicalTypeId::BIGINT) ||
		    function.varargs.id() != LogicalTypeId::INVALID || function.GetBindCallback() != JSONReadFunctionData::Bind) {
			continue;
		}
		auto have = function.function.target<raw_function_t>();
		if (have && *have == fast) {
			continue; // this database's already
		}
		function.function = fast;
		function.SetInitStateCallback(InitDocuments);
	}
}

} // namespace

void RegisterJSON(ExtensionLoader &loader) {
	Replace(loader, "json_value", Extract<JSONCommon::JSONValue>);
	for (auto name : {"json_extract", "json_extract_path"}) {
		Replace(loader, name, Extract<ExtractFromVal>);
	}
	for (auto name : {"json_extract_string", "json_extract_path_text", "->>"}) {
		Replace(loader, name, Extract<ExtractStringFromVal>);
	}
}

} // namespace rb
} // namespace duckdb
