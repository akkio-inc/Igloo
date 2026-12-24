//===----------------------------------------------------------------------===//
// A checked, non-owning view of a little-endian portable roaring bitmap.
// BLOB payloads (including the directory after a run mask) can be unaligned.
//===----------------------------------------------------------------------===//
#pragma once

#include "rb_bitmap.hpp"
#include "rb_memory.hpp"

#include <cstring>

namespace duckdb {
namespace rb {

//! Igloo can return a check failure in place of a cohort's bitmap.
inline void CheckBitmapError(const string_t &blob) {
	constexpr char prefix[] = "igloo: ";
	if (blob.GetSize() >= sizeof(prefix) - 1 && blob.GetSize() < 1024 &&
	    std::memcmp(blob.GetData(), prefix, sizeof(prefix) - 1) == 0) {
		throw InvalidInputException(blob.GetString());
	}
}

struct PortableView {
	static uint16_t Read16(const char *p) {
		uint16_t v;
		std::memcpy(&v, p, sizeof(v));
		return croaring_letoh16(v);
	}
	static uint32_t Read32(const char *p) {
		uint32_t v;
		std::memcpy(&v, p, sizeof(v));
		return croaring_letoh32(v);
	}
	static uint64_t Read64(const char *p) {
		uint64_t v;
		std::memcpy(&v, p, sizeof(v));
		return croaring_letoh64(v);
	}

	struct Container {
		const char *data;
		uint32_t card;
		bool run;

		bool Bitset() const {
			return !run && card > roaring::internal::DEFAULT_MAX_SIZE;
		}
		uint32_t Size() const {
			return run ? 2 + 4 * Read16(data) : Bitset() ? 8192 : 2 * card;
		}
		uint32_t Count() const {
			return run ? Read16(data) : card;
		}
		uint32_t Start(uint32_t i) const {
			return Read16(data + (run ? 2 + i * 4 : i * 2));
		}
		uint32_t End(uint32_t i, uint32_t start) const {
			return start + (run ? Read16(data + 4 + i * 4) : 0);
		}
		bool Bit(uint32_t id) const {
			return (data[id >> 3] & (1U << (id & 7))) != 0;
		}
		bool Contains(uint16_t id) const {
			if (Bitset()) {
				return Bit(id);
			}
			uint32_t lo = 0, hi = Count();
			while (lo < hi) {
				auto mid = (lo + hi) / 2;
				if (Start(mid) <= id) {
					lo = mid + 1;
				} else {
					hi = mid;
				}
			}
			return lo && id <= End(lo - 1, Start(lo - 1));
		}
		uint32_t BitCount(uint32_t start, uint32_t end) const {
			uint32_t sum = 0;
			for (uint32_t i = start / 64; i <= end / 64; ++i) {
				auto word = Read64(data + i * 8);
				if (i == start / 64) {
					word &= UINT64_MAX << (start & 63);
				}
				if (i == end / 64) {
					word &= UINT64_MAX >> (63 - (end & 63));
				}
				sum += __builtin_popcountll(word);
			}
			return sum;
		}
		uint32_t Intersection(const Container &other) const {
			if (card == 65536 || other.card == 65536) {
				return MinValue(card, other.card);
			}
			uint32_t sum = 0;
			if (Bitset() && other.Bitset()) {
				for (uint32_t i = 0; i < 8192; i += 8) {
					sum += __builtin_popcountll(Read64(data + i) & Read64(other.data + i));
				}
			} else if (Bitset() || other.Bitset()) {
				const auto &bits = Bitset() ? *this : other;
				const auto &values = Bitset() ? other : *this;
				for (uint32_t i = 0; i < values.Count(); ++i) {
					auto start = values.Start(i);
					sum += values.run ? bits.BitCount(start, values.End(i, start)) : bits.Bit(start);
				}
			} else {
				// Arrays are runs of length one.
				uint32_t i = 0, j = 0;
				while (i < Count() && j < other.Count()) {
					auto a = Start(i), b = other.Start(j);
					auto x = End(i, a), y = other.End(j, b);
					auto first = MaxValue(a, b), last = MinValue(x, y);
					sum += first <= last ? last - first + 1 : 0;
					i += x <= y;
					j += y <= x;
				}
			}
			return sum;
		}
	};

	const char *base = nullptr;
	uint32_t count = 0;
	uint32_t directory = 0;
	uint32_t payload = 0;
	bool runs = false;
	uint64_t cardinality = 0;
	idx_t decoded_size = 0;

	bool HasOffsets() const {
		return !runs || count >= roaring::internal::NO_OFFSET_THRESHOLD;
	}
	uint16_t Key(uint32_t i) const {
		return Read16(base + directory + 4 * i);
	}
	Container At(uint32_t i, const char *p) const {
		return {p, uint32_t(Read16(base + directory + 4 * i + 2)) + 1,
		        runs && (base[4 + i / 8] & (1U << (i & 7)))};
	}
	uint32_t Offset(uint32_t i) const {
		if (HasOffsets()) {
			return Read32(base + directory + 4 * (count + i));
		}
		// A bitmap with runs and fewer than four containers omits offsets.
		auto pos = payload;
		for (uint32_t k = 0; k < i; ++k) {
			pos += At(k, base + pos).Size();
		}
		return pos;
	}

	PortableView() = default;
	explicit PortableView(const string_t &blob) : base(blob.GetData()) {
		using namespace roaring::internal;
		CheckBitmapError(blob);
		const auto size = blob.GetSize();
		auto invalid = [&]() {
			throw InvalidInputException("rb: invalid bitmap BLOB (%u bytes, inconsistent portable format)", size);
		};
		if (size < 4) {
			invalid();
		}
		const auto cookie = Read32(base);
		if (cookie == SERIAL_COOKIE_NO_RUNCONTAINER && size >= 8) {
			count = Read32(base + 4);
			directory = 8;
		} else if ((cookie & 65535) == SERIAL_COOKIE) {
			count = 1 + (cookie >> 16);
			runs = true;
			directory = 4 + (count + 7) / 8;
		} else {
			invalid();
		}
		payload = directory + count * (HasOffsets() ? 8 : 4);
		if (count > 65536 || payload > size) {
			invalid();
		}

		// Charge the same logical bitmap as a decoded read, including the
		// directory and the storage for each container. No payload is copied.
		decoded_size = sizeof(roaring_bitmap_t) + count * (sizeof(container_t *) + sizeof(uint16_t) + sizeof(uint8_t));
		auto pos = payload;
		for (uint32_t i = 0; i < count; ++i) {
			if ((i && Key(i) <= Key(i - 1)) || (HasOffsets() && Offset(i) != pos)) {
				invalid();
			}
			auto part = At(i, base + pos);
			if ((part.run && size - pos < 2) || part.Size() > size - pos) {
				invalid();
			}
			// Match CRoaring's internal validation before trusting a header count.
			if (part.run) {
				uint32_t total = 0, prev = 0;
				for (uint32_t j = 0; j < part.Count(); ++j) {
					auto start = part.Start(j), end = part.End(j, start);
					if (end > 65535 || (j && start <= prev + 1)) {
						invalid();
					}
					total += end - start + 1;
					prev = end;
				}
				if (total != part.card) {
					invalid();
				}
				decoded_size += sizeof(run_container_t) + part.Size() - 2;
			} else if (part.Bitset()) {
				uint32_t total = 0;
				for (uint32_t j = 0; j < 8192; j += 8) {
					total += __builtin_popcountll(Read64(part.data + j));
				}
				if (total != part.card) {
					invalid();
				}
				// CRoaring requests aligned words. The memory hook charges
				// both the alignment slack and its 32-byte aligned header.
				idx_t alignment = 32;
#if CROARING_IS_X64
				if (croaring_hardware_support() & ROARING_SUPPORTS_AVX512) {
					alignment = 64;
				}
#endif
				decoded_size += sizeof(bitset_container_t) + part.Size() + alignment + 32;
			} else {
				uint32_t bad = 0;
				for (uint32_t j = 1; j < part.card; ++j) {
					bad |= Read16(part.data + 2 * j) <= Read16(part.data + 2 * (j - 1));
				}
				if (bad) {
					invalid();
				}
				decoded_size += sizeof(array_container_t) + part.Size();
			}
			cardinality += part.card;
			pos += part.Size();
		}
		if (pos != size) {
			invalid();
		}
	}

	bool Contains(uint32_t id) const {
		const auto high = id >> 16;
		uint32_t lo = 0, hi = count;
		while (lo < hi) {
			auto mid = (lo + hi) / 2;
			if (Key(mid) < high) {
				lo = mid + 1;
			} else {
				hi = mid;
			}
		}
		return lo < count && Key(lo) == high && At(lo, base + Offset(lo)).Contains(static_cast<uint16_t>(id));
	}

	//! When every input key already has a bitset, union directly from
	//! the BLOB. The caller repairs the cardinalities after the last union.
	bool OrIntoBitsets(roaring_bitmap_t &target) const {
		using namespace roaring::internal;
		auto &array = target.high_low_container;
		if (runs || !count || !array.size || Key(0) < array.keys[0] || Key(count - 1) > array.keys[array.size - 1] ||
		    array.keys[array.size - 1] - array.keys[0] + 1 != array.size) {
			return false;
		}
		for (uint32_t i = 0; i < count; ++i) {
			if (array.typecodes[Key(i) - array.keys[0]] != BITSET_CONTAINER_TYPE) {
				return false;
			}
		}
		for (uint32_t i = 0; i < count; ++i) {
			auto dest = static_cast<bitset_container_t *>(array.containers[Key(i) - array.keys[0]]);
			auto part = At(i, base + Offset(i));
			if (part.Bitset()) {
				for (uint32_t j = 0; j < BITSET_CONTAINER_SIZE_IN_WORDS; ++j) {
					dest->words[j] |= Read64(part.data + 8 * j);
				}
			} else {
				for (uint32_t j = 0; j < part.card; ++j) {
					auto low = Read16(part.data + 2 * j);
					dest->words[low >> 6] |= uint64_t(1) << (low & 63);
				}
			}
			dest->cardinality = BITSET_UNKNOWN_CARDINALITY;
		}
		return true;
	}

	uint64_t Intersection(const PortableView &other) const {
		uint64_t sum = 0;
		uint32_t i = 0, j = 0;
		while (i < count && j < other.count) {
			auto a = Key(i), b = other.Key(j);
			if (a == b) {
				sum += At(i, base + Offset(i)).Intersection(other.At(j, other.base + other.Offset(j)));
			}
			i += a <= b;
			j += b <= a;
		}
		return sum;
	}
};

//! AccountScope owns allocation deltas. A borrowed view has no allocation,
//! so charge its decoded footprint explicitly for the duration of the call.
struct ViewCharge {
	Account &account;
	int64_t bytes;
	ViewCharge(Account &account, idx_t size) : account(account), bytes(static_cast<int64_t>(size)) {
		account.Add(bytes);
	}
	~ViewCharge() {
		account.Add(-bytes);
	}
};

} // namespace rb
} // namespace duckdb
