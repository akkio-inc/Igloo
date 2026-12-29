//===----------------------------------------------------------------------===//
// rb: copies of tables' data files in DuckDB's own format, on local disk.
//
// Warm or cold, a scan of an Iceberg table decodes its Parquet again: DuckDB
// keeps the files' bytes in memory, not what they decode to. Queries over
// DuckDB's own format take a little over half the CPU. So Igloo copies the
// files that queries keep reading, those of their columns that they read, into
// DuckDB databases beside its read cache, one a file, and scans read the copy.
//
// The copy stands in for one data file, below everything that says which rows
// a query may see. An Iceberg data file is written once, under a name of its
// own, and never changes, so a copy cannot go stale: a commit adds files that
// have no copy yet, and a snapshot lists the files it is made of, copied or
// not. DuckDB-Iceberg still picks the snapshot and its files, maps the file's
// columns to the table's by field id, and applies its deletes, by the row's
// place in the file, which the copy keeps.
//
// A pass before DuckDB's optimizers puts CachingInterface between a scan and
// its Parquet reader. Where a file has a copy, it opens a CopyReader, which
// reads the copy a row group at a time in the file's order. If the copy cannot
// do what the scan asks (a column it lacks, a nested one, a filter over a cast),
// the CopyReader hands over to the Parquet reader.
//
// Each copy is a database of its own, written once and then attached read-only.
// Its name is not valid UTF-8 and it is hidden, so SQL cannot name it: it holds
// rows that policies may hide from whoever asks. A copy that gives way to
// others is detached and its file deleted. Transactions that read it keep it,
// and its file open without a name, until they end, as they keep what they hold
// in memory. In one database for all copies, DuckDB would keep the lock of the
// transaction that made a copy while any older one read another, so that no
// later copy could be written out.
//
// Copies do not outlive the process: they are deleted when Igloo stops, when it
// starts, and by igloo_decoded_cache_clear, which erasure requests need.
//===----------------------------------------------------------------------===//
#include "rb_bitmap.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/stream_query_result.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckdb/storage/storage_manager.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table_storage_info.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <atomic>
#include <bitset>
#include <chrono>
#include <thread>

namespace duckdb {
namespace rb {

using Clock = std::chrono::steady_clock;

//! Reads of a column before it is worth copying: files read once, as by a load or a backfill, are not.
static constexpr idx_t READS_TO_COPY = 2;
//! The most files whose reads are counted; past it the counts start again.
static constexpr idx_t MAX_COUNTED = 100000;
//! Every so many reads all counts halve, so that what was hot last week gives way.
static constexpr idx_t READS_TO_AGE = 100000;
//! How long after a file without room was last read the read cache is to make room for it: two of Igloo's
//! measurements of the disk.
static constexpr std::chrono::minutes WANTED_FOR {10};

//! The columns a scan reads.
struct ScanColumns {
	//! Their field ids, in order.
	vector<int32_t> ids;
	//! Whether a copy could give them. A scan of none wants a file's count alone, which Parquet's footer has, and
	//! nested columns are not copied.
	bool copyable = false;
};

//! What the Parquet reader made of a file's columns: names, types and field ids. Files made alike share one, or the
//! counts of a wide table's files would take gigabytes.
struct FileSchema {
	vector<MultiFileColumnDefinition> columns;
	unordered_map<int32_t, idx_t> by_id;
};

struct ColumnReads {
	int32_t id;
	uint32_t reads;
};

struct CountedFile {
	idx_t reads = 0;
	//! The reads at which to try to copy it, or to copy more of its columns: more after each try.
	idx_t copy_at = READS_TO_COPY;
	idx_t tries = 0;
	//! Reads of each column, by field id.
	vector<ColumnReads> columns;
	shared_ptr<FileSchema> schema;
	//! When it became worth copying.
	Clock::time_point since;
	//! The file cannot be copied.
	bool refused = false;
};

struct CopiedFile {
	//! The name its database is attached under, and its file.
	string database;
	string path;
	shared_ptr<FileSchema> schema;
	//! Where each of the file's columns is in the copy, if it is.
	vector<optional_idx> places;
	idx_t bytes = 0;
	weak_ptr<AttachedDatabase> attached;
	//! It could not be read, as from a failing disk.
	atomic<bool> bad {false};
};

//! A copy that gave way. The disk has its bytes until the last transaction that read it ends.
struct RetiredFile {
	weak_ptr<AttachedDatabase> attached;
	idx_t bytes;
	Clock::time_point since;
};

//! A file there was no room for: the bytes it needs, what copies must be let take for it to fit, and when it was last
//! read.
struct DeniedFile {
	idx_t need;
	idx_t fits;
	Clock::time_point read;
};

struct DecodedCache : public ObjectCacheEntry {
	static string ObjectType() {
		return "igloo_decoded_cache";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		// Never evicted: it says what the database on disk holds.
		return optional_idx();
	}

	mutex lock;
	string dir;
	//! Only files under it are copied: the warehouse, as the read cache keeps no others.
	string root;
	//! Smaller files are not copied: a copy takes half a megabyte, however few its rows.
	idx_t min_file = 0;
	//! How long a file waits once it is worth copying, for the other queries of a dashboard to say what they read,
	//! and how long a new copy waits for one that gave way to be read no more, before others give way.
	std::chrono::milliseconds settle {0};
	idx_t max_bytes = 0;
	idx_t next_copy = 0;
	idx_t reads = 0;
	unordered_map<string, CountedFile> counted;
	unordered_map<string, shared_ptr<FileSchema>> schemas;
	//! The files worth copying.
	unordered_set<string> hot;
	unordered_map<string, DeniedFile> denied;
	unordered_map<string, shared_ptr<CopiedFile>> copied;
	vector<RetiredFile> retired;
	//! The connections making a copy.
	vector<ClientContext *> working;

	//! Held while a file is copied, and while copies are deleted.
	mutex copying;
	atomic<bool> on {false};
	atomic<idx_t> stopping {0};
	atomic<idx_t> hits {0}, misses {0}, handed_over {0}, evicted {0};

	static string Local(const string &path) {
		return StringUtil::StartsWith(path, "file://") ? path.substr(7) : path;
	}

	bool Covers(const OpenFileInfo &file) const {
		if (file.extended_info) {
			// The size in the table's manifest.
			auto size = file.extended_info->options.find("file_size");
			if (size != file.extended_info->options.end() && !size->second.IsNull() &&
			    size->second.GetValue<idx_t>() < min_file) {
				return false;
			}
		}
		return StringUtil::StartsWith(Local(file.path), root);
	}

	//! Counts a read of path and returns its copy if it has one.
	shared_ptr<CopiedFile> Find(const string &path, const ScanColumns &wanted) {
		lock_guard<mutex> guard(lock);
		if (++reads % READS_TO_AGE == 0) {
			for (auto &file : counted) {
				file.second.reads /= 2;
				file.second.copy_at = MaxValue(file.second.copy_at / 2, READS_TO_COPY);
				for (auto &column : file.second.columns) {
					column.reads /= 2;
				}
			}
			denied.clear();
		}
		if (counted.size() >= MAX_COUNTED && !counted.count(path)) {
			Forget();
		}
		auto &file = counted[path];
		file.reads++;
		idx_t at = 0;
		for (auto id : wanted.ids) {
			while (at < file.columns.size() && file.columns[at].id < id) {
				at++;
			}
			if (at == file.columns.size() || file.columns[at].id != id) {
				file.columns.insert(file.columns.begin() + NumericCast<int64_t>(at), ColumnReads {id, 0});
			}
			file.columns[at].reads++;
		}
		auto it = copied.find(path);
		shared_ptr<CopiedFile> copy = it == copied.end() || it->second->bad ? nullptr : it->second;
		if (!copy) {
			misses++;
		}
		Consider(path, file, copy.get());
		return copy;
	}

	//! Keeps what the Parquet reader made of a file once it may be worth copying.
	void Learn(const string &path, const vector<MultiFileColumnDefinition> &columns) {
		{
			lock_guard<mutex> guard(lock);
			auto it = counted.find(path);
			if (it == counted.end() || it->second.schema || it->second.refused || it->second.reads < READS_TO_COPY) {
				return;
			}
		}
		string key;
		Describe(columns, key);
		lock_guard<mutex> guard(lock);
		auto &file = counted[path];
		auto &schema = schemas[key];
		if (!schema) {
			schema = make_shared_ptr<FileSchema>();
			schema->columns = columns;
			for (idx_t i = 0; i < columns.size(); i++) {
				if (columns[i].identifier.type().id() == LogicalTypeId::INTEGER && !columns[i].identifier.IsNull()) {
					schema->by_id[columns[i].GetIdentifierFieldId()] = i;
				}
			}
		}
		file.schema = schema;
		// A file without field ids is read by its columns' names, which a rename changes.
		file.refused = schema->by_id.size() != columns.size();
		auto it = copied.find(path);
		Consider(path, file, it == copied.end() ? nullptr : it->second.get());
	}

	//! The file's columns that scans keep reading, in the file's order. The lock is held.
	static vector<idx_t> Wanted(const CountedFile &file) {
		vector<idx_t> wanted;
		for (auto &column : file.columns) {
			auto it = file.schema->by_id.find(column.id);
			// One added since the file was written is not in it.
			if (column.reads >= READS_TO_COPY && it != file.schema->by_id.end() &&
			    !file.schema->columns[it->second].type.IsNested()) {
				wanted.push_back(it->second);
			}
		}
		std::sort(wanted.begin(), wanted.end());
		return wanted;
	}

	//! The bytes that copies take, and those that gave way but are still read. The lock is held.
	idx_t Bytes() {
		idx_t bytes = 0;
		for (auto &file : copied) {
			bytes += file.second->bytes;
		}
		for (idx_t i = 0; i < retired.size();) {
			if (retired[i].attached.expired()) {
				retired.erase(retired.begin() + NumericCast<int64_t>(i));
				continue;
			}
			bytes += retired[i++].bytes;
		}
		return bytes;
	}

	//! Starts the counts again. The lock is held.
	void Forget() {
		counted.clear();
		schemas.clear();
		hot.clear();
		denied.clear();
	}

private:
	//! Notes whether a file has become worth copying. The lock is held.
	void Consider(const string &path, CountedFile &file, optional_ptr<CopiedFile> copy) {
		if (file.refused || !file.schema || hot.count(path)) {
			return;
		}
		auto no_room = denied.find(path);
		if (no_room != denied.end()) {
			no_room->second.read = Clock::now();
		}
		if (file.reads < file.copy_at &&
		    (no_room == denied.end() || max_bytes < no_room->second.fits)) {
			return;
		}
		for (auto place : Wanted(file)) {
			if (!copy || !copy->places[place].IsValid()) {
				file.since = Clock::now();
				hot.insert(path);
				return;
			}
		}
	}

	static void Describe(const vector<MultiFileColumnDefinition> &columns, string &key) {
		for (auto &column : columns) {
			key += column.name + '\0' + column.type.ToString() + '\0' + column.identifier.ToString() + '\0';
			Describe(column.children, key);
			key += '\1';
		}
	}
};

static shared_ptr<DecodedCache> CacheOf(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<DecodedCache>(DecodedCache::ObjectType());
}

//===--------------------------------------------------------------------===//
// Reading a copy
//===--------------------------------------------------------------------===//
//! The table that a copy's database has.
static constexpr const char *COPY_TABLE = "copy";

//! What one thread holds while it scans a copy.
struct CopyScan {
	TableScanState state;
	//! The columns the scan asked for, then the row's place in the file: only with deletes.
	DataChunk with_rows;
	SelectionVector kept;
	SelectionVector window;

	CopyScan() : kept(STANDARD_VECTOR_SIZE) {
	}
};

class CopyReader : public BaseFileReader {
public:
	CopyReader(OpenFileInfo file_p, shared_ptr<DecodedCache> cache_p, shared_ptr<CopiedFile> copy_p,
	           MultiFileReaderInterface &parquet_p, idx_t file_idx_p, const MultiFileBindData &bind_data_p)
	    : BaseFileReader(std::move(file_p)), cache(std::move(cache_p)), copy(std::move(copy_p)), parquet(parquet_p),
	      file_idx(file_idx_p), bind_data(bind_data_p) {
		columns = copy->schema->columns;
		file_columns = columns.size();
	}

	string GetReaderType() const override {
		return "decoded";
	}

	void AddVirtualColumn(column_t id) override {
		virtual_columns.push_back(id);
	}

	//! By now the scan's columns, filters and deletes are set: reads the copy, or hands over to Parquet.
	void PrepareReader(ClientContext &context, GlobalTableFunctionState &gstate) override {
		if (Opened(context)) {
			cache->hits++;
			return;
		}
		cache->handed_over++;
		copy.reset();
		inner = parquet.CreateReader(context, gstate, file, file_idx, bind_data);
		inner->file_list_idx = file_list_idx;
		inner->columns = columns;
		inner->column_ids = column_ids;
		inner->column_indexes = column_indexes;
		inner->filters = filters ? filters->Copy() : nullptr;
		for (auto &entry : expression_map) {
			inner->expression_map[entry.first] = entry.second->Copy();
		}
		inner->cast_map = cast_map;
		inner->deletion_filter = std::move(deletion_filter);
		for (auto id : virtual_columns) {
			inner->AddVirtualColumn(id);
		}
		inner->PrepareReader(context, gstate);
	}

	//! Called with the scan's lock held: takes the next row group that may hold rows, so that rows come in the
	//! file's order, as Parquet's do.
	bool TryInitializeScan(ClientContext &context, GlobalTableFunctionState &gstate,
	                       LocalTableFunctionState &lstate) override {
		if (inner) {
			return inner->TryInitializeScan(context, gstate, lstate);
		}
		auto &scan = ScanOf(lstate);
		if (scan.state.GetColumnIds().empty()) {
			scan.state.Initialize(storage_ids, context, filters.get());
			if (deletion_filter) {
				scan.with_rows.Initialize(BufferAllocator::Get(context), scan_types);
			}
		}
		return Reading([&]() { return storage->NextParallelScan(context, groups, scan.state) > 0; });
	}

	void PrepareScan(ClientContext &context, GlobalTableFunctionState &gstate, LocalTableFunctionState &lstate) override {
		if (inner) {
			inner->PrepareScan(context, gstate, lstate);
		}
	}

	AsyncResult Scan(ClientContext &context, GlobalTableFunctionState &gstate, LocalTableFunctionState &lstate,
	                 DataChunk &chunk) override {
		if (inner) {
			return inner->Scan(context, gstate, lstate, chunk);
		}
		auto &scan = ScanOf(lstate);
		if (!deletion_filter) {
			Reading([&]() { storage->Scan(*transaction, chunk, scan.state); });
			return chunk.size() > 0 ? SourceResultType::HAVE_MORE_OUTPUT : SourceResultType::FINISHED;
		}
		while (true) {
			scan.with_rows.Reset();
			Reading([&]() { storage->Scan(*transaction, scan.with_rows, scan.state); });
			auto count = scan.with_rows.size();
			if (count == 0) {
				chunk.SetCardinality(0);
				return SourceResultType::FINISHED;
			}
			auto kept = Undeleted(scan, count);
			if (kept == 0) {
				continue;
			}
			for (idx_t i = 0; i < chunk.ColumnCount(); i++) {
				chunk.data[i].Reference(scan.with_rows.data[i]);
			}
			chunk.SetCardinality(count);
			if (kept < count) {
				chunk.Slice(scan.kept, kept);
			}
			return SourceResultType::HAVE_MORE_OUTPUT;
		}
	}

	void FinishFile(ClientContext &context, GlobalTableFunctionState &gstate) override {
		if (inner) {
			inner->FinishFile(context, gstate);
		}
	}

	double GetProgressInFile(ClientContext &context) override {
		return inner ? inner->GetProgressInFile(context) : BaseFileReader::GetProgressInFile(context);
	}

private:
	//! Runs read. If the copy cannot be read, as from a failing disk, the statement fails, and later ones read Parquet.
	template <class READ>
	auto Reading(READ &&read) -> decltype(read()) {
		try {
			return read();
		} catch (std::exception &ex) {
			ErrorData error(ex);
			switch (error.Type()) {
			case ExceptionType::IO:
			case ExceptionType::SERIALIZATION:
				copy->bad = true;
				break;
			case ExceptionType::INTERNAL:
			case ExceptionType::FATAL:
				copy->bad = true;
				// As it is, DuckDB would answer nothing more, to any session.
				throw IOException("%s", error.RawMessage());
			default:
				break;
			}
			throw;
		}
	}

	bool Opened(ClientContext &context) {
		try {
			return Reading([&]() { return OpenCopy(context); });
		} catch (std::exception &) {
			if (copy->bad) {
				return false;
			}
			throw;
		}
	}

	bool OpenCopy(ClientContext &context) {
		// A scan of no columns wants the file's count alone, which Parquet's footer has.
		if (!expression_map.empty() || !cast_map.empty() || column_indexes.empty()) {
			return false;
		}
		vector<StorageIndex> ids;
		vector<LogicalType> types;
		for (idx_t i = 0; i < column_indexes.size(); i++) {
			auto column = column_indexes[i].GetPrimaryIndex();
			if (column >= file_columns) {
				// A column the scan makes up: the row's place in the file is the copy's row id.
				auto made_up = column - file_columns;
				if (made_up >= virtual_columns.size() ||
				    virtual_columns[made_up] != MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER ||
				    (filters && filters->filters.count(i))) {
					return false;
				}
				ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
				types.push_back(LogicalType::BIGINT);
				continue;
			}
			if (column_indexes[i].HasChildren() || !copy->places[column].IsValid()) {
				return false;
			}
			ids.emplace_back(copy->places[column].GetIndex());
			types.push_back(columns[column].type);
		}
		if (deletion_filter) {
			ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
			types.push_back(LogicalType::BIGINT);
		}
		auto db = DatabaseManager::Get(context).GetDatabase(context, copy->database);
		if (!db) {
			// It gave way meanwhile.
			return false;
		}
		storage_ids = std::move(ids);
		scan_types = std::move(types);
		transaction = DuckTransaction::Get(context, *db);
		storage = db->GetCatalog().GetEntry<TableCatalogEntry>(context, DEFAULT_SCHEMA, COPY_TABLE).GetStorage();
		storage->InitializeParallelScan(context, groups, column_indexes);
		return true;
	}

	CopyScan &ScanOf(LocalTableFunctionState &lstate) {
		lock_guard<mutex> guard(scans_lock);
		auto &scan = scans[&lstate];
		if (!scan) {
			scan = make_uniq<CopyScan>();
		}
		return *scan;
	}

	//! Selects the rows of scan.with_rows that no delete covers into scan.kept, and returns how many.
	idx_t Undeleted(CopyScan &scan, idx_t count) {
		auto &places = scan.with_rows.data.back();
		places.Flatten(count);
		auto rows = FlatVector::GetData<row_t>(places);
		idx_t kept = 0;
		for (idx_t i = 0; i < count;) {
			// Deletes answer for a run of a file's rows, and a filter leaves gaps between those of a vector.
			auto first = rows[i];
			auto last = i;
			while (last + 1 < count && rows[last + 1] - first < row_t(STANDARD_VECTOR_SIZE)) {
				last++;
			}
			auto span = idx_t(rows[last] - first) + 1;
			auto alive = deletion_filter->Filter(first, span, scan.window);
			std::bitset<STANDARD_VECTOR_SIZE> live;
			for (idx_t j = 0; j < alive; j++) {
				live.set(scan.window.get_index(j));
			}
			for (; i <= last; i++) {
				if (live.test(idx_t(rows[i] - first))) {
					scan.kept.set_index(kept++, i);
				}
			}
		}
		return kept;
	}

	shared_ptr<DecodedCache> cache;
	shared_ptr<CopiedFile> copy;
	MultiFileReaderInterface &parquet;
	idx_t file_idx;
	const MultiFileBindData &bind_data;
	idx_t file_columns;
	vector<column_t> virtual_columns;

	//! The Parquet reader, where the copy will not do.
	shared_ptr<BaseFileReader> inner;

	optional_ptr<DataTable> storage;
	optional_ptr<DuckTransaction> transaction;
	vector<StorageIndex> storage_ids;
	vector<LogicalType> scan_types;
	ParallelTableScanState groups;
	mutex scans_lock;
	unordered_map<LocalTableFunctionState *, unique_ptr<CopyScan>> scans;
};

//! Between a scan and its Parquet reader: opens the copies of the files that have one.
struct CachingInterface : public MultiFileReaderInterface {
	CachingInterface(unique_ptr<MultiFileReaderInterface> parquet_p, shared_ptr<DecodedCache> cache_p)
	    : parquet(std::move(parquet_p)), cache(std::move(cache_p)) {
	}

	unique_ptr<MultiFileReaderInterface> parquet;
	shared_ptr<DecodedCache> cache;
	ScanColumns wanted;

	shared_ptr<BaseFileReader> CreateReader(ClientContext &context, GlobalTableFunctionState &gstate,
	                                        const OpenFileInfo &file, idx_t file_idx,
	                                        const MultiFileBindData &bind_data) override {
		if (!cache->on || !wanted.copyable || !cache->Covers(file)) {
			return parquet->CreateReader(context, gstate, file, file_idx, bind_data);
		}
		if (auto copy = cache->Find(file.path, wanted)) {
			return make_shared_ptr<CopyReader>(file, cache, std::move(copy), *parquet, file_idx, bind_data);
		}
		auto reader = parquet->CreateReader(context, gstate, file, file_idx, bind_data);
		cache->Learn(file.path, reader->columns);
		return reader;
	}

	unique_ptr<GlobalTableFunctionState> InitializeGlobalState(ClientContext &context, MultiFileBindData &bind_data,
	                                                           MultiFileGlobalState &global_state) override {
		auto &columns = bind_data.reader_bind.schema.empty() ? bind_data.columns : bind_data.reader_bind.schema;
		wanted = ScanColumns();
		bool nested = false;
		for (auto &index : global_state.column_indexes) {
			auto column = index.GetPrimaryIndex();
			if (column >= columns.size()) {
				// One the scan makes up, as the file's name.
				continue;
			}
			auto &identifier = columns[column].identifier;
			nested |= columns[column].type.IsNested() || identifier.IsNull() ||
			          identifier.type().id() != LogicalTypeId::INTEGER;
			if (!nested) {
				wanted.ids.push_back(columns[column].GetIdentifierFieldId());
			}
		}
		std::sort(wanted.ids.begin(), wanted.ids.end());
		wanted.ids.erase(std::unique(wanted.ids.begin(), wanted.ids.end()), wanted.ids.end());
		wanted.copyable = !nested && !wanted.ids.empty();
		return parquet->InitializeGlobalState(context, bind_data, global_state);
	}

	// The rest is the Parquet reader's.
	void InitializeInterface(ClientContext &context, MultiFileReader &reader, MultiFileList &file_list) override {
		parquet->InitializeInterface(context, reader, file_list);
	}
	unique_ptr<BaseFileReaderOptions> InitializeOptions(ClientContext &context,
	                                                    optional_ptr<TableFunctionInfo> info) override {
		return parquet->InitializeOptions(context, info);
	}
	bool ParseCopyOption(ClientContext &context, const string &key, const vector<Value> &values,
	                     BaseFileReaderOptions &options, vector<string> &expected_names,
	                     vector<LogicalType> &expected_types) override {
		return parquet->ParseCopyOption(context, key, values, options, expected_names, expected_types);
	}
	bool ParseOption(ClientContext &context, const string &key, const Value &val, MultiFileOptions &file_options,
	                 BaseFileReaderOptions &options) override {
		return parquet->ParseOption(context, key, val, file_options, options);
	}
	void FinalizeCopyBind(ClientContext &context, BaseFileReaderOptions &options, const vector<string> &expected_names,
	                      const vector<LogicalType> &expected_types) override {
		parquet->FinalizeCopyBind(context, options, expected_names, expected_types);
	}
	unique_ptr<TableFunctionData> InitializeBindData(MultiFileBindData &multi_file_data,
	                                                 unique_ptr<BaseFileReaderOptions> options) override {
		return parquet->InitializeBindData(multi_file_data, std::move(options));
	}
	void BindReader(ClientContext &context, vector<LogicalType> &return_types, vector<string> &names,
	                MultiFileBindData &bind_data) override {
		parquet->BindReader(context, return_types, names, bind_data);
	}
	void FinalizeBindData(MultiFileBindData &multi_file_data) override {
		parquet->FinalizeBindData(multi_file_data);
	}
	void GetBindInfo(const TableFunctionData &bind_data, BindInfo &info) override {
		parquet->GetBindInfo(bind_data, info);
	}
	optional_idx MaxThreads(const MultiFileBindData &bind_data, const MultiFileGlobalState &global_state,
	                        FileExpandResult expand_result) override {
		return parquet->MaxThreads(bind_data, global_state, expand_result);
	}
	unique_ptr<LocalTableFunctionState> InitializeLocalState(ExecutionContext &context,
	                                                         GlobalTableFunctionState &gstate) override {
		return parquet->InitializeLocalState(context, gstate);
	}
	shared_ptr<BaseFileReader> CreateReader(ClientContext &context, GlobalTableFunctionState &gstate,
	                                        BaseUnionData &union_data, const MultiFileBindData &bind_data) override {
		return parquet->CreateReader(context, gstate, union_data, bind_data);
	}
	shared_ptr<BaseFileReader> CreateReader(ClientContext &context, const OpenFileInfo &file,
	                                        BaseFileReaderOptions &options,
	                                        const MultiFileOptions &file_options) override {
		return parquet->CreateReader(context, file, options, file_options);
	}
	void FinishReading(ClientContext &context, GlobalTableFunctionState &global_state,
	                   LocalTableFunctionState &local_state) override {
		parquet->FinishReading(context, global_state, local_state);
	}
	unique_ptr<NodeStatistics> GetCardinality(const MultiFileBindData &bind_data, idx_t file_count) override {
		return parquet->GetCardinality(bind_data, file_count);
	}
	unique_ptr<NodeStatistics> GetCardinality(ClientContext &context, const MultiFileBindData &bind_data,
	                                          idx_t file_count) override {
		return parquet->GetCardinality(context, bind_data, file_count);
	}
	void GetVirtualColumns(ClientContext &context, MultiFileBindData &bind_data, virtual_column_map_t &result) override {
		parquet->GetVirtualColumns(context, bind_data, result);
	}
	unique_ptr<MultiFileReaderInterface> Copy() override {
		return make_uniq<CachingInterface>(parquet->Copy(), cache);
	}
	FileGlobInput GetGlobInput() override {
		return parquet->GetGlobInput();
	}
};

static void Interpose(LogicalOperator &op, shared_ptr<DecodedCache> &cache) {
	for (auto &child : op.children) {
		Interpose(*child, cache);
	}
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return;
	}
	auto &get = op.Cast<LogicalGet>();
	// Only a table's data files: a file read by its path may change under the same name.
	if (get.function.name != "iceberg_scan" || !get.bind_data) {
		return;
	}
	auto &bind_data = get.bind_data->Cast<MultiFileBindData>();
	if (!bind_data.interface || dynamic_cast<CachingInterface *>(bind_data.interface.get())) {
		return;
	}
	bind_data.interface = make_uniq<CachingInterface>(std::move(bind_data.interface), cache);
}

static void PreOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	if (!plan) {
		return;
	}
	auto cache = CacheOf(DatabaseInstance::GetDatabase(input.context));
	if (cache->on) {
		Interpose(*plan, cache);
	}
}

//===--------------------------------------------------------------------===//
// Making copies
//===--------------------------------------------------------------------===//
static shared_ptr<AttachedDatabase> Attach(DatabaseInstance &db, const string &name, const string &path,
                                           AccessMode mode) {
	AttachInfo info;
	info.name = name;
	info.path = path;
	unordered_map<string, Value> none;
	AttachOptions options(none, mode);
	options.visibility = AttachVisibility::HIDDEN;
	// It does not outlive the process, so it needs no log to recover from.
	options.recovery_mode = RecoveryMode::NO_WAL_WRITES;
	Connection con(db);
	con.BeginTransaction();
	auto attached = DatabaseManager::Get(*con.context).AttachDatabase(*con.context, info, options);
	con.Commit();
	return attached;
}

//! Has no scan find the database again. Transactions that read it keep it, and its file open, until they end.
static void Detach(DatabaseInstance &db, const string &name) {
	Connection con(db);
	con.BeginTransaction();
	DatabaseManager::Get(*con.context).DetachDatabase(*con.context, name, OnEntryNotFound::RETURN_NULL);
	con.Commit();
}

//! Has copies give way: deletes their files.
static void Retire(DatabaseInstance &db, DecodedCache &cache, const vector<string> &paths) {
	auto &fs = FileSystem::GetFileSystem(db);
	for (auto &path : paths) {
		shared_ptr<CopiedFile> copy;
		{
			lock_guard<mutex> guard(cache.lock);
			auto it = cache.copied.find(path);
			if (it == cache.copied.end()) {
				continue;
			}
			copy = std::move(it->second);
			cache.copied.erase(it);
			cache.retired.push_back(RetiredFile {copy->attached, copy->bytes, Clock::now()});
		}
		Detach(db, copy->database);
		fs.TryRemoveFile(copy->path);
	}
}

//! Deletes every copy, and whatever else is in their directory. cache.copying is held.
static void Clear(DatabaseInstance &db, DecodedCache &cache) {
	vector<string> paths;
	{
		lock_guard<mutex> guard(cache.lock);
		for (auto &file : cache.copied) {
			paths.push_back(file.first);
		}
		cache.Forget();
	}
	Retire(db, cache, paths);
	auto &fs = FileSystem::GetFileSystem(db);
	fs.CreateDirectory(cache.dir);
	vector<string> files;
	fs.ListFiles(cache.dir, [&](const string &name, bool is_dir) {
		if (!is_dir) {
			files.push_back(fs.JoinPath(cache.dir, name));
		}
	});
	for (auto &file : files) {
		fs.RemoveFile(file);
	}
}

//! Interrupts a copy being made, and returns with cache.copying held.
static unique_lock<mutex> Stop(DecodedCache &cache) {
	cache.stopping++;
	unique_lock<mutex> copying(cache.copying, std::defer_lock);
	while (!copying.try_lock()) {
		{
			// Again and again: a statement that is only starting forgets an interrupt.
			lock_guard<mutex> guard(cache.lock);
			for (auto context : cache.working) {
				context->Interrupt();
			}
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(10));
	}
	cache.stopping--;
	return copying;
}

enum class Room {
	ENOUGH,
	//! Once the transactions that read what gave way have ended, as they soon may.
	SOON,
	NONE
};

//! A file to copy, and which of its columns.
struct Candidate {
	string path;
	shared_ptr<FileSchema> schema;
	vector<idx_t> columns;
	idx_t reads = 0;
	//! What it is known to need, from an earlier try.
	idx_t need = 0;
};

//! Makes room for need bytes of a copy of next. If there is not enough, copies of files read at most half as often
//! give way, the least often read first. Files read about as often would replace one another for good.
static Room MakeRoom(DatabaseInstance &db, DecodedCache &cache, idx_t need, const Candidate &next) {
	vector<string> leave;
	{
		lock_guard<mutex> guard(cache.lock);
		auto bytes = cache.Bytes();
		if (bytes + need <= cache.max_bytes) {
			return Room::ENOUGH;
		}
		auto staying = bytes;
		for (auto &copy : cache.retired) {
			staying -= copy.since > Clock::now() - cache.settle ? copy.bytes : 0;
		}
		vector<pair<idx_t, string>> coldest;
		for (auto &file : cache.copied) {
			auto seen = cache.counted.find(file.first);
			coldest.emplace_back(seen == cache.counted.end() ? 0 : seen->second.reads, file.first);
		}
		std::sort(coldest.begin(), coldest.end());
		idx_t reads = 0;
		for (auto &file : coldest) {
			if (staying + need <= cache.max_bytes) {
				break;
			}
			staying -= cache.copied[file.second]->bytes;
			leave.push_back(file.second);
			reads = 2 * file.first;
		}
		if (staying + need > cache.max_bytes) {
			return Room::NONE;
		}
		if (reads > next.reads) {
			// Then it is tried again, however often it was before.
			cache.counted[next.path].copy_at = reads;
			return Room::NONE;
		}
		cache.evicted += leave.size();
	}
	Retire(db, cache, leave);
	lock_guard<mutex> guard(cache.lock);
	return cache.Bytes() + need <= cache.max_bytes ? Room::ENOUGH : Room::SOON;
}

//! A connection to stream a file's rows from. When an exception destroys a connection, DuckDB leaves its statement's
//! tasks to run without the state they use, on its threads and in later statements, which take over their queue. This
//! ends the statement first.
struct StreamConnection : public Connection {
	explicit StreamConnection(DatabaseInstance &db) : Connection(db) {
	}
	~StreamConnection() {
		try {
			// So that a task that is running does not read on.
			context->Interrupt();
			context->Destroy();
		} catch (std::exception &) { // NOLINT: it writes DuckDB's log once the statement has ended
		}
	}
};

//! While it lives, what stops the cache can interrupt con.
struct Working {
	Working(DecodedCache &cache_p, Connection &con) : cache(cache_p), context(con.context.get()) {
		lock_guard<mutex> guard(cache.lock);
		cache.working.push_back(context);
	}
	~Working() {
		lock_guard<mutex> guard(cache.lock);
		cache.working.erase(std::find(cache.working.begin(), cache.working.end(), context));
	}
	DecodedCache &cache;
	ClientContext *context;
};

//! Takes the most read file worth copying, or none.
static Candidate Take(DecodedCache &cache) {
	Candidate next;
	lock_guard<mutex> guard(cache.lock);
	auto settled = Clock::now() - cache.settle;
	for (auto it = cache.hot.begin(); it != cache.hot.end();) {
		auto file = cache.counted.find(*it);
		if (file == cache.counted.end()) {
			it = cache.hot.erase(it);
			continue;
		}
		if (file->second.reads > next.reads && file->second.since <= settled) {
			next.path = *it;
			next.reads = file->second.reads;
		}
		it++;
	}
	if (next.path.empty()) {
		return next;
	}
	cache.hot.erase(next.path);
	auto &file = cache.counted[next.path];
	// The next try waits for as many reads again, unless MakeRoom finds how many it takes.
	file.tries++;
	file.copy_at = file.reads + (READS_TO_COPY << MinValue<idx_t>(file.tries, 20));
	next.schema = file.schema;
	next.columns = DecodedCache::Wanted(file);
	auto denied = cache.denied.find(next.path);
	if (denied != cache.denied.end()) {
		next.need = denied->second.need;
		cache.denied.erase(denied);
	}
	return next;
}

static unique_ptr<MaterializedQueryResult> Run(Connection &con, const string &query) {
	auto result = con.Query(query);
	if (result->HasError()) {
		result->ThrowError();
	}
	return result;
}

//! A copy's database and file while it is made, deleted unless it is kept.
struct Unfinished {
	Unfinished(DatabaseInstance &db_p, string name_p, string path_p)
	    : db(db_p), name(std::move(name_p)), path(std::move(path_p)) {
	}
	~Unfinished() {
		if (keep) {
			return;
		}
		try {
			Detach(db, name);
			FileSystem::GetFileSystem(db).TryRemoveFile(path);
		} catch (std::exception &) { // NOLINT: the next clear deletes the file
		}
	}
	DatabaseInstance &db;
	string name;
	string path;
	bool keep = false;
};

//! The bytes of the strings in vector's first count rows, if it is of strings.
static idx_t StringBytes(Vector &vector, idx_t count) {
	if (vector.GetType().InternalType() != PhysicalType::VARCHAR) {
		return 0;
	}
	UnifiedVectorFormat rows;
	vector.ToUnifiedFormat(count, rows);
	auto strings = UnifiedVectorFormat::GetData<string_t>(rows);
	idx_t bytes = 0;
	for (idx_t i = 0; i < count; i++) {
		auto row = rows.sel->get_index(i);
		bytes += rows.validity.RowIsValid(row) ? strings[row].GetSize() : 0;
	}
	return bytes;
}

//! Writes the rows of query, which ends with each row's place in its file, to a new database. Returns false if they
//! take more than room.
static bool Fill(ClientContext &caller, DatabaseInstance &db, DecodedCache &cache, Connection &reader,
                 const string &query, const vector<LogicalType> &types, const Unfinished &made, idx_t room) {
	auto attached = Attach(db, made.name, made.path, AccessMode::READ_WRITE);
	Connection writer(db);
	Working writing(cache, writer);
	auto &context = *writer.context;
	writer.BeginTransaction();
	{
		MetaTransaction::Get(context).UseDatabase(attached);
		MetaTransaction::Get(context).ModifyDatabase(*attached, DatabaseModificationType::CREATE_CATALOG_ENTRY |
		                                                            DatabaseModificationType::INSERT_DATA);
		auto &catalog = attached->GetCatalog();
		auto info = make_uniq<CreateTableInfo>(made.name, DEFAULT_SCHEMA, COPY_TABLE);
		for (idx_t i = 0; i < types.size(); i++) {
			info->columns.AddColumn(ColumnDefinition("c" + to_string(i), types[i]));
		}
		catalog.CreateTable(context, std::move(info));

		auto rows = reader.SendQuery(query);
		if (rows->HasError()) {
			rows->ThrowError();
		}
		InternalAppender appender(context, catalog.GetEntry<TableCatalogEntry>(context, DEFAULT_SCHEMA, COPY_TABLE));
		DataChunk values;
		values.InitializeEmpty(types);
		int64_t place = 0;
		// DuckDB writes several row groups at once. Strings are what it may store many times larger than Parquet does.
		idx_t written = 0, unwritten = 0;
		while (true) {
			auto chunk = rows->Fetch();
			if (rows->HasError()) {
				rows->ThrowError();
			}
			if (cache.stopping || caller.interrupted) {
				throw InterruptException();
			}
			if (!chunk || chunk->size() == 0) {
				break;
			}
			// A row's place in the copy is its place in the file, or deletes would take other rows.
			auto &places = chunk->data.back();
			places.Flatten(chunk->size());
			for (idx_t i = 0; i < chunk->size(); i++) {
				if (FlatVector::GetData<int64_t>(places)[i] != place++) {
					throw IOException("rows came out of the file's order: %s", query);
				}
			}
			for (idx_t i = 0; i < types.size(); i++) {
				values.data[i].Reference(chunk->data[i]);
				unwritten += StringBytes(chunk->data[i], chunk->size());
			}
			values.SetCardinality(*chunk);
			appender.AppendDataChunk(values);
			auto bytes = attached->GetStorageManager().GetDatabaseSize().bytes;
			if (bytes != written) {
				written = bytes;
				unwritten = 0;
			}
			if (written + unwritten > room) {
				appender.Clear();
				return false;
			}
		}
		appender.Close();
	}
	writer.Commit();
	writer.BeginTransaction();
	attached->GetTransactionManager().Checkpoint(context, false);
	writer.Commit();
	attached.reset();
	Detach(db, made.name);
	return true;
}

//! Copies a file, unless there is no room. Returns false if it should be tried again as soon as may be.
static bool Copy(ClientContext &caller, DatabaseInstance &db, DecodedCache &cache, const Candidate &next) {
	auto refuse = [&]() {
		lock_guard<mutex> guard(cache.lock);
		cache.counted[next.path].refused = true;
		return true;
	};
	auto no_room = [&](idx_t need) {
		lock_guard<mutex> guard(cache.lock);
		cache.denied[next.path] = DeniedFile {need, cache.Bytes() + need, Clock::now()};
		return true;
	};
	if (FileSystem::HasGlob(next.path)) {
		// read_parquet would look for files like it.
		return refuse();
	}
	StreamConnection reader(db);
	Working reading(cache, reader);
	// In the file's order, whatever the server's default is: deletes go by the row's place.
	Run(reader, "SET SESSION preserve_insertion_order = true");
	// Iceberg's scans cache a file as of no version, since it never changes. Checking that would drop all that DuckDB
	// holds of it in memory.
	Run(reader, "SET SESSION validate_external_file_cache = 'NO_VALIDATION'");
	auto file = "read_parquet('" + StringUtil::Replace(next.path, "'", "''") + "', hive_partitioning = false)";
	auto whole = reader.Prepare("SELECT * FROM " + file);
	if (whole->HasError()) {
		whole->error.Throw();
	}
	auto &columns = next.schema->columns;
	auto &found = whole->GetTypes();
	if (found.size() != columns.size()) {
		return refuse();
	}
	string select, names, renamed;
	for (idx_t i = 0; i < columns.size(); i++) {
		if (found[i] != columns[i].type) {
			return refuse();
		}
		renamed += (i ? ", c" : "c") + to_string(i);
	}
	for (auto column : next.columns) {
		select += "#" + to_string(column + 1) + ", ";
		names += (names.empty() ? "'" : ", '") + StringUtil::Replace(columns[column].name, "'", "''") + "'";
	}
	auto size = Run(reader, "SELECT coalesce(sum(total_compressed_size), 0)::UBIGINT FROM parquet_metadata('" +
	                            StringUtil::Replace(next.path, "'", "''") + "') WHERE path_in_schema IN (" + names + ")");
	// A guess: DuckDB's compression makes other sizes of the same rows.
	auto need = MaxValue(next.need, size->GetValue(0, 0).GetValue<idx_t>());
	switch (MakeRoom(db, cache, need, next)) {
	case Room::NONE:
		return no_room(need);
	case Room::SOON:
		return false;
	default:
		break;
	}

	auto copy = make_shared_ptr<CopiedFile>();
	copy->schema = next.schema;
	copy->places.resize(columns.size());
	vector<LogicalType> types;
	for (auto column : next.columns) {
		copy->places[column] = types.size();
		types.push_back(columns[column].type);
	}
	idx_t room;
	string id;
	{
		lock_guard<mutex> guard(cache.lock);
		room = cache.max_bytes - cache.Bytes();
		id = to_string(cache.next_copy++);
	}
	auto &fs = FileSystem::GetFileSystem(db);
	// Not valid UTF-8, as the names DuckDB gives the databases read_duckdb attaches: SQL cannot say it.
	copy->database = "\x80igloo_copy_" + id;
	copy->path = fs.JoinPath(cache.dir, id + ".duckdb");
	Unfinished file_made(db, copy->database + "_new", copy->path + ".new");
	// A column of the file's called file_row_number would hide DuckDB's.
	auto query = "SELECT " + select + "file_row_number FROM " + file + " AS f(" + renamed + ")";
	if (!Fill(caller, db, cache, reader, query, types, file_made, room)) {
		// The guess was too low, and the file needs more than the room there was.
		return no_room(room + need);
	}
	// It is never written again.
	fs.MoveFile(file_made.path, copy->path);
	file_made.path = copy->path;
	file_made.name = copy->database;
	auto attached = Attach(db, copy->database, copy->path, AccessMode::READ_ONLY);
	copy->attached = attached;
	copy->bytes = attached->GetStorageManager().GetDatabaseSize().bytes;
	if (copy->bytes > room) {
		// Its last rows were written after the last look at its size.
		return no_room(copy->bytes);
	}
	file_made.keep = true;
	Retire(db, cache, {next.path});
	lock_guard<mutex> guard(cache.lock);
	cache.copied[next.path] = std::move(copy);
	return true;
}

//! Copies the most read file worth it, and returns its path, or an empty string if there is nothing to do now.
static string CopyNext(ClientContext &caller, DatabaseInstance &db, DecodedCache &cache, idx_t max_bytes) {
	lock_guard<mutex> one_at_a_time(cache.copying);
	if (!cache.on || cache.stopping) {
		return string();
	}
	vector<string> bad;
	{
		lock_guard<mutex> guard(cache.lock);
		cache.max_bytes = max_bytes;
		for (auto &file : cache.copied) {
			if (file.second->bad) {
				bad.push_back(file.first);
			}
		}
	}
	Retire(db, cache, bad);
	auto next = Take(cache);
	if (next.path.empty()) {
		return string();
	}
	if (next.columns.empty() || Copy(caller, db, cache, next)) {
		return next.path;
	}
	lock_guard<mutex> guard(cache.lock);
	cache.hot.insert(next.path);
	cache.counted[next.path].tries--;
	return string();
}

//===--------------------------------------------------------------------===//
// What Igloo calls
//===--------------------------------------------------------------------===//
// Opening, copying and clearing run statements of their own, so they must not run on one of DuckDB's threads. At the
// end of a statement DuckDB joins its threads if their number is to change. A thread that is itself running
// statements would wait for that to end, and it for the thread, for good. So these are table functions that do their
// work when they are bound, which the caller's thread does, and return its result.
struct DoneData : public TableFunctionData {
	explicit DoneData(Value result_p) : result(std::move(result_p)) {
	}
	Value result;
};

struct DoneState : public GlobalTableFunctionState {
	bool returned = false;
};

static unique_ptr<GlobalTableFunctionState> DoneInit(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<DoneState>();
}

static void DoneFunction(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<DoneState>();
	if (state.returned) {
		return;
	}
	state.returned = true;
	output.SetValue(0, 0, input.bind_data->Cast<DoneData>().result);
	output.SetCardinality(1);
}

static unique_ptr<FunctionData> Done(Value result, vector<LogicalType> &types, vector<string> &names) {
	types.push_back(result.type());
	names.emplace_back("result");
	return make_uniq<DoneData>(std::move(result));
}

//! igloo_decoded_cache_open(directory, root, settle_ms, min_file_bytes): turns the cache on, empty, for the files under root. The
//! directory is its own.
static unique_ptr<FunctionData> OpenBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &types, vector<string> &names) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto cache = CacheOf(db);
	auto copying = Stop(*cache);
	cache->dir = input.inputs[0].GetValue<string>();
	cache->root = DecodedCache::Local(input.inputs[1].GetValue<string>());
	cache->settle = std::chrono::milliseconds(input.inputs[2].GetValue<int64_t>());
	cache->min_file = NumericCast<idx_t>(input.inputs[3].GetValue<int64_t>());
	Clear(db, *cache);
	cache->on = true;
	return Done(Value::BOOLEAN(true), types, names);
}

//! igloo_decoded_cache_copy(max_bytes): copies one file, if copies then take no more than max_bytes, and returns its
//! path, or NULL if there is nothing to copy now.
static unique_ptr<FunctionData> CopyBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &types, vector<string> &names) {
	auto &db = DatabaseInstance::GetDatabase(context);
	string path;
	try {
		path = CopyNext(context, db, *CacheOf(db), NumericCast<idx_t>(input.inputs[0].GetValue<int64_t>()));
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() == ExceptionType::INTERRUPT) {
			if (context.interrupted) {
				throw InterruptException();
			}
			// The cache was emptied.
			return Done(Value(LogicalType::VARCHAR), types, names);
		}
		// Whatever became of the copy, it is no reason for DuckDB to stop, as it does on some errors.
		throw IOException("%s", error.RawMessage());
	}
	return Done(path.empty() ? Value(LogicalType::VARCHAR) : Value(path), types, names);
}

//! igloo_decoded_cache_clear(): deletes every copy, and stops one being made.
static unique_ptr<FunctionData> ClearBind(ClientContext &context, TableFunctionBindInput &, vector<LogicalType> &types,
                                          vector<string> &names) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto cache = CacheOf(db);
	if (cache->on) {
		auto copying = Stop(*cache);
		Clear(db, *cache);
	}
	return Done(Value::BOOLEAN(true), types, names);
}

//! igloo_decoded_cache_close(): turns the cache off and deletes what it kept.
static unique_ptr<FunctionData> CloseBind(ClientContext &context, TableFunctionBindInput &, vector<LogicalType> &types,
                                          vector<string> &names) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto cache = CacheOf(db);
	if (cache->on.exchange(false)) {
		auto copying = Stop(*cache);
		Clear(db, *cache);
	}
	return Done(Value::BOOLEAN(true), types, names);
}

//! igloo_decoded_cache_stats(room): files copied and the bytes they take; scans of files that read a copy, had none, or
//! had one that would not do; copies that gave way to others; the bytes wanted by files there was no room for, as many of
//! them as fit in room; and the files to copy now.
static void StatsFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto cache = CacheOf(DatabaseInstance::GetDatabase(state.GetContext()));
	lock_guard<mutex> guard(cache->lock);
	child_list_t<Value> stats;
	stats.emplace_back("files", Value::UBIGINT(cache->copied.size()));
	stats.emplace_back("bytes", Value::UBIGINT(cache->Bytes()));
	stats.emplace_back("hits", Value::UBIGINT(cache->hits));
	stats.emplace_back("misses", Value::UBIGINT(cache->misses));
	stats.emplace_back("handed_over", Value::UBIGINT(cache->handed_over));
	stats.emplace_back("evicted", Value::UBIGINT(cache->evicted));
	idx_t wanted = 0;
	auto since = Clock::now() - WANTED_FOR;
	auto room = args.data[0].GetValue(0).GetValue<idx_t>();
	for (auto &file : cache->denied) {
		wanted += file.second.read >= since && file.second.need <= room - wanted ? file.second.need : 0;
	}
	stats.emplace_back("wanted", Value::UBIGINT(wanted));
	idx_t waiting = 0;
	for (auto &path : cache->hot) {
		waiting += cache->counted[path].since <= Clock::now() - cache->settle;
	}
	stats.emplace_back("waiting", Value::UBIGINT(waiting));
	result.Reference(Value::STRUCT(std::move(stats)));
}

void RegisterDecoded(ExtensionLoader &loader, DBConfig &config) {
	child_list_t<LogicalType> stats;
	for (auto name : {"files", "bytes", "hits", "misses", "handed_over", "evicted", "wanted", "waiting"}) {
		stats.emplace_back(name, LogicalType::UBIGINT);
	}
	ScalarFunction read("igloo_decoded_cache_stats", {LogicalType::UBIGINT}, LogicalType::STRUCT(stats), StatsFunction);
	read.SetVolatile();
	loader.RegisterFunction(read);
	loader.RegisterFunction(
	    TableFunction("igloo_decoded_cache_open",
	                  {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT},
	                  DoneFunction, OpenBind, DoneInit));
	loader.RegisterFunction(
	    TableFunction("igloo_decoded_cache_copy", {LogicalType::BIGINT}, DoneFunction, CopyBind, DoneInit));
	loader.RegisterFunction(TableFunction("igloo_decoded_cache_close", {}, DoneFunction, CloseBind, DoneInit));
	loader.RegisterFunction(TableFunction("igloo_decoded_cache_clear", {}, DoneFunction, ClearBind, DoneInit));
	OptimizerExtension extension;
	extension.pre_optimize_function = PreOptimize;
	OptimizerExtension::Register(config, std::move(extension));
}

} // namespace rb
} // namespace duckdb
