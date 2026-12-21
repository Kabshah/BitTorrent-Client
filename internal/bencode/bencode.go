// Package bencode implements the BitTorrent bencode serialization format.
package bencode

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Decode parses bencoded data into Go values.
// Integers become int64, strings become []byte,
// lists become []interface{}, dicts become map[string]interface{}.
func Decode(data []byte) (interface{}, error) {
	v, rest, err := decode(data)
	if err != nil {
		return nil, err
	}
	if len(rest) != 0 {
		return nil, fmt.Errorf("bencode: %d trailing bytes after value", len(rest))
	}
	return v, nil
}

// Prefix is a decoded value plus any remaining bytes after it.
type Prefix struct {
	Value interface{}
	Rest  []byte
}

// DecodePrefix decodes the first value in data, returning the rest.
// Useful for messages with a bencoded dict followed by raw bytes.
func DecodePrefix(data []byte) (Prefix, error) {
	v, rest, err := decode(data)
	if err != nil {
		return Prefix{}, err
	}
	return Prefix{Value: v, Rest: rest}, nil
}

// RawDictValue returns the raw bytes of the value stored under key in the
// bencoded dict that starts data, exactly as encoded. Decoding and
// re-encoding a dict is not the same thing: key order is normalised and
// duplicate keys are lost, and hashes such as the BitTorrent info hash
// cover the original bytes.
func RawDictValue(data []byte, key string) ([]byte, error) {
	if len(data) == 0 || data[0] != 'd' {
		return nil, fmt.Errorf("bencode: expected dict")
	}
	rest := data[1:]
	for {
		if len(rest) == 0 {
			return nil, fmt.Errorf("bencode: unterminated dict")
		}
		if rest[0] == 'e' {
			return nil, fmt.Errorf("bencode: no key %q", key)
		}
		k, afterKey, err := decodeString(rest)
		if err != nil {
			return nil, fmt.Errorf("bencode: dict key: %w", err)
		}
		_, afterValue, err := decode(afterKey)
		if err != nil {
			return nil, fmt.Errorf("bencode: dict value: %w", err)
		}
		if string(k.([]byte)) == key {
			return afterKey[:len(afterKey)-len(afterValue)], nil
		}
		rest = afterValue
	}
}

func decode(data []byte) (interface{}, []byte, error) {
	if len(data) == 0 {
		return nil, nil, fmt.Errorf("bencode: unexpected end of input")
	}
	switch c := data[0]; {
	case c >= '0' && c <= '9':
		return decodeString(data)
	case c == 'i':
		return decodeInt(data)
	case c == 'l':
		return decodeList(data)
	case c == 'd':
		return decodeDict(data)
	default:
		return nil, nil, fmt.Errorf("bencode: invalid type byte %q", c)
	}
}

func decodeString(data []byte) (interface{}, []byte, error) {
	colon := -1
	for i, c := range data {
		if c == ':' {
			colon = i
			break
		}
		if i > 20 {
			return nil, nil, fmt.Errorf("bencode: string length too long")
		}
	}
	if colon == -1 {
		return nil, nil, fmt.Errorf("bencode: missing colon in string")
	}
	n, err := strconv.Atoi(string(data[:colon]))
	if err != nil || n < 0 {
		return nil, nil, fmt.Errorf("bencode: bad string length: %v", err)
	}
	start := colon + 1
	end := start + n
	if end > len(data) {
		return nil, nil, fmt.Errorf("bencode: string exceeds input")
	}
	return data[start:end], data[end:], nil
}

func decodeInt(data []byte) (interface{}, []byte, error) {
	end := -1
	for i, c := range data {
		if c == 'e' {
			end = i
			break
		}
	}
	if end == -1 {
		return nil, nil, fmt.Errorf("bencode: missing end of integer")
	}
	n, err := strconv.ParseInt(string(data[1:end]), 10, 64)
	if err != nil {
		return nil, nil, fmt.Errorf("bencode: bad integer: %v", err)
	}
	return n, data[end+1:], nil
}

func decodeList(data []byte) (interface{}, []byte, error) {
	rest := data[1:]
	list := []interface{}{}
	for {
		if len(rest) == 0 {
			return nil, nil, fmt.Errorf("bencode: unterminated list")
		}
		if rest[0] == 'e' {
			return list, rest[1:], nil
		}
		var v interface{}
		var err error
		v, rest, err = decode(rest)
		if err != nil {
			return nil, nil, err
		}
		list = append(list, v)
	}
}

func decodeDict(data []byte) (interface{}, []byte, error) {
	rest := data[1:]
	dict := map[string]interface{}{}
	for {
		if len(rest) == 0 {
			return nil, nil, fmt.Errorf("bencode: unterminated dict")
		}
		if rest[0] == 'e' {
			return dict, rest[1:], nil
		}
		key, rest2, err := decodeString(rest)
		if err != nil {
			return nil, nil, fmt.Errorf("bencode: dict key: %w", err)
		}
		val, rest3, err := decode(rest2)
		if err != nil {
			return nil, nil, fmt.Errorf("bencode: dict value: %w", err)
		}
		dict[string(key.([]byte))] = val
		rest = rest3
	}
}

// Encode serializes Go values back into bencode.
// Supported: int, int64, string, []byte, []interface{}, map[string]interface{}.
func Encode(v interface{}) ([]byte, error) {
	var buf strings.Builder
	if err := encode(&buf, v); err != nil {
		return nil, err
	}
	return []byte(buf.String()), nil
}

func encode(buf *strings.Builder, v interface{}) error {
	switch val := v.(type) {
	case int:
		encodeInt(buf, int64(val))
	case int64:
		encodeInt(buf, val)
	case string:
		buf.WriteString(strconv.Itoa(len(val)))
		buf.WriteByte(':')
		buf.WriteString(val)
	case []byte:
		buf.WriteString(strconv.Itoa(len(val)))
		buf.WriteByte(':')
		buf.Write(val)
	case []interface{}:
		buf.WriteByte('l')
		for _, item := range val {
			if err := encode(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte('e')
	case map[string]interface{}:
		buf.WriteByte('d')
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if err := encode(buf, k); err != nil {
				return err
			}
			if err := encode(buf, val[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('e')
	default:
		return fmt.Errorf("bencode: unsupported type %T", v)
	}
	return nil
}

func encodeInt(buf *strings.Builder, n int64) {
	buf.WriteByte('i')
	buf.WriteString(strconv.FormatInt(n, 10))
	buf.WriteByte('e')
}
