package event

import (
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"strings"
	"sync"
	"time"
)

// crockford is the Crockford base32 alphabet used by ULIDs.
const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// ULID is a 128-bit Universally Unique Lexicographically Sortable Identifier:
// 48 bits of millisecond time followed by 80 bits of entropy.
type ULID [16]byte

// String encodes the ULID as 26 Crockford base32 characters.
func (u ULID) String() string {
	var out [26]byte
	// 130 bits of output for 128 bits of input: the first char carries 3 bits.
	var acc uint64
	bits := 2 // pad two zero bits at the front
	j := 0
	for i := 0; i < 16; i++ {
		acc = acc<<8 | uint64(u[i])
		bits += 8
		for bits >= 5 {
			bits -= 5
			out[j] = crockford[(acc>>uint(bits))&31]
			j++
		}
	}
	return string(out[:])
}

// Time returns the timestamp embedded in the ULID.
func (u ULID) Time() time.Time {
	ms := uint64(u[0])<<40 | uint64(u[1])<<32 | uint64(u[2])<<24 | uint64(u[3])<<16 | uint64(u[4])<<8 | uint64(u[5])
	return time.UnixMilli(int64(ms)).UTC()
}

// ParseULID decodes a 26-character Crockford base32 ULID.
func ParseULID(s string) (ULID, error) {
	var u ULID
	if len(s) != 26 {
		return u, errors.New("ulid: must be 26 characters")
	}
	if strings.IndexByte("01234567", s[0]) < 0 {
		return u, errors.New("ulid: timestamp overflow")
	}
	var acc uint64
	bits := 0
	j := 0
	for i := 0; i < 26; i++ {
		v := strings.IndexByte(crockford, upper(s[i]))
		if v < 0 {
			return u, errors.New("ulid: invalid character")
		}
		acc = acc<<5 | uint64(v)
		bits += 5
		if i == 0 {
			bits -= 2 // drop the two padding bits
			acc &= 0x7
		}
		for bits >= 8 && j < 16 {
			bits -= 8
			u[j] = byte(acc >> uint(bits))
			j++
		}
	}
	return u, nil
}

func upper(c byte) byte {
	if c >= 'a' && c <= 'z' {
		return c - 32
	}
	return c
}

func putTime(u *ULID, t time.Time) {
	ms := uint64(t.UnixMilli())
	u[0] = byte(ms >> 40)
	u[1] = byte(ms >> 32)
	u[2] = byte(ms >> 24)
	u[3] = byte(ms >> 16)
	u[4] = byte(ms >> 8)
	u[5] = byte(ms)
}

var (
	mu       sync.Mutex
	lastMS   int64
	lastRand [10]byte
)

// NewULID returns a new ULID for time t. IDs generated in the same
// millisecond by this process are strictly increasing.
func NewULID(t time.Time) ULID {
	mu.Lock()
	defer mu.Unlock()
	var u ULID
	putTime(&u, t)
	ms := t.UnixMilli()
	if ms == lastMS {
		// Monotonic: increment the previous entropy.
		for i := 9; i >= 0; i-- {
			lastRand[i]++
			if lastRand[i] != 0 {
				break
			}
		}
	} else {
		if _, err := rand.Read(lastRand[:]); err != nil {
			panic("adc: crypto/rand failed: " + err.Error())
		}
		lastMS = ms
	}
	copy(u[6:], lastRand[:])
	return u
}

// DeterministicULID returns a ULID whose time part is t and whose entropy
// is derived from key. The same (t, key) always gives the same id, which
// makes re-imports idempotent.
func DeterministicULID(t time.Time, key []byte) ULID {
	var u ULID
	putTime(&u, t)
	h := sha256.Sum256(key)
	copy(u[6:], h[:10])
	return u
}
