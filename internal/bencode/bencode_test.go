package bencode

import (
	"bytes"
	"reflect"
	"testing"
)

func TestDecodeInt(t *testing.T) {
	v, err := Decode([]byte("i42e"))
	if err != nil {
		t.Fatal(err)
	}
	if v != int64(42) {
		t.Fatalf("got %v (%T), want int64(42)", v, v)
	}
}

func TestDecodeNegativeInt(t *testing.T) {
	v, err := Decode([]byte("i-7e"))
	if err != nil {
		t.Fatal(err)
	}
	if v != int64(-7) {
		t.Fatalf("got %v, want -7", v)
	}
}

func TestDecodeString(t *testing.T) {
	v, err := Decode([]byte("5:hello"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(v.([]byte), []byte("hello")) {
		t.Fatalf("got %q, want hello", v)
	}
}

func TestDecodeList(t *testing.T) {
	v, err := Decode([]byte("l4:spami1ee"))
	if err != nil {
		t.Fatal(err)
	}
	list, ok := v.([]interface{})
	if !ok || len(list) != 2 {
		t.Fatalf("bad list: %v", v)
	}
	if string(list[0].([]byte)) != "spam" || list[1] != int64(1) {
		t.Fatalf("bad contents: %v", list)
	}
}

func TestDecodeDict(t *testing.T) {
	v, err := Decode([]byte("d3:bari5e4:spaml1:a1:bee"))
	if err != nil {
		t.Fatal(err)
	}
	d, ok := v.(map[string]interface{})
	if !ok {
		t.Fatalf("not a dict: %T", v)
	}
	if d["bar"] != int64(5) {
		t.Fatalf("d[bar] = %v", d["bar"])
	}
	inner, ok := d["spam"].([]interface{})
	if !ok || len(inner) != 2 {
		t.Fatalf("d[spam] bad: %v", d["spam"])
	}
}

func TestDecodeErrors(t *testing.T) {
	cases := []string{
		"",                // empty
		"i",               // unterminated int
		"ie",              // bad int
		"5:hi",            // string exceeds input
		"9:hello",         // short string
		"l1:a",            // unterminated list
		"d1:a",            // unterminated dict
		"x1:a",            // bad type byte
		"d1:a1:be1:b1:ce", // unsorted keys is actually decodable; use trailing bytes instead
		"i1eXX",           // trailing bytes
	}
	for _, c := range cases {
		if _, err := Decode([]byte(c)); err == nil {
			t.Errorf("Decode(%q) = nil error, want error", c)
		}
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	value := map[string]interface{}{
		"spam":    []interface{}{[]byte("a"), int64(2), []byte("bb")},
		"number":  int64(-15),
		"bstring": []byte("raw bytes"),
		"nested":  map[string]interface{}{"x": int64(0)},
	}
	raw, err := Encode(value)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Decode(raw)
	if err != nil {
		t.Fatalf("decode of %q: %v", raw, err)
	}
	if !reflect.DeepEqual(decoded, value) {
		t.Fatalf("round trip mismatch:\n got %#v\nwant %#v", decoded, value)
	}
}

func TestEncodeDictSortedKeys(t *testing.T) {
	raw, err := Encode(map[string]interface{}{"b": int64(1), "a": int64(2)})
	if err != nil {
		t.Fatal(err)
	}
	// Sorted key order is required by the bencode spec for dict hashing.
	if string(raw) != "d1:ai2e1:bi1ee" {
		t.Fatalf("got %q, want sorted key order", raw)
	}
}

func TestDecodePrefix(t *testing.T) {
	p, err := DecodePrefix([]byte("d1:ai1eeTRAILING"))
	if err != nil {
		t.Fatal(err)
	}
	d, ok := p.Value.(map[string]interface{})
	if !ok || d["a"] != int64(1) {
		t.Fatalf("bad value: %v", p.Value)
	}
	if string(p.Rest) != "TRAILING" {
		t.Fatalf("rest = %q, want TRAILING", p.Rest)
	}
}

func TestRawDictValue(t *testing.T) {
	// An inner dict, with an "e" inside a string value.
	info := "d" + "1:zi1e" + "1:a2:ee" + "e"
	raw := []byte("d3:foo3:bar4:info" + info + "6:pieces5:hello" + "e")
	got, err := RawDictValue(raw, "info")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != info {
		t.Fatalf("got %q, want %q", got, info)
	}
	// The key may also be the last one in the dict.
	if got, err = RawDictValue(raw, "pieces"); err != nil || string(got) != "5:hello" {
		t.Fatalf("pieces = %q, %v", got, err)
	}
	cases := []struct{ data, key string }{
		{"", "info"},             // empty
		{"l4:spame", "info"},     // not a dict
		{"d3:foo3:bar", "info"},  // unterminated
		{"d3:foo3:bare", "info"}, // key absent
		{"d4:infod1:a", "info"},  // value itself is truncated
	}
	for _, c := range cases {
		if _, err := RawDictValue([]byte(c.data), c.key); err == nil {
			t.Errorf("RawDictValue(%q, %q) = nil error, want error", c.data, c.key)
		}
	}
}

func TestEncodeUnsupportedType(t *testing.T) {
	if _, err := Encode(struct{}{}); err == nil {
		t.Fatal("expected error for unsupported type")
	}
}
