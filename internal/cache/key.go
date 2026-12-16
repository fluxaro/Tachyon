package cache

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/fluxaro/tachyon/internal/provider"
)

// KeyPrefix is prepended to all L1 cache keys to allow schema evolution.
const KeyPrefix = "v1:"

// CanonicalKey computes a deterministic SHA-256 cache key with a "v1:" prefix
// over the tenant namespace, public model alias, redacted messages, and all
// generation parameters (including unknown Extra fields), excluding stream,
// stream_options, and user.
func CanonicalKey(namespace, publicModel string, req *provider.ChatRequest) (string, error) {
	if req == nil {
		return "", fmt.Errorf("cache: nil request")
	}

	// Shallow copy so we never mutate the caller's request.
	normReq := *req
	normReq.Model = publicModel
	normReq.Stream = false
	normReq.StreamOptions = nil
	normReq.User = ""

	if len(req.Extra) > 0 {
		filtered := make(map[string]json.RawMessage, len(req.Extra))
		maps.Copy(filtered, req.Extra)
		delete(filtered, "stream")
		delete(filtered, "stream_options")
		delete(filtered, "user")
		normReq.Extra = filtered
	}

	raw, err := json.Marshal(normReq)
	if err != nil {
		return "", fmt.Errorf("cache: marshal request: %w", err)
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return "", fmt.Errorf("cache: decode request for canonicalization: %w", err)
	}

	envelope := map[string]any{
		"v":   Version,
		"ns":  namespace,
		"req": decoded,
	}

	var buf bytes.Buffer
	buf.Grow(len(raw) + len(namespace) + 32)
	if err := writeCanonical(&buf, envelope); err != nil {
		return "", fmt.Errorf("cache: canonicalize: %w", err)
	}

	sum := sha256.Sum256(buf.Bytes())
	return KeyPrefix + hex.EncodeToString(sum[:]), nil
}

func writeCanonical(buf *bytes.Buffer, v any) error {
	switch val := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if val {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case string:
		b, err := json.Marshal(val)
		if err != nil {
			return err
		}
		buf.Write(b)
	case int:
		buf.WriteString(strconv.Itoa(val))
	case int64:
		buf.WriteString(strconv.FormatInt(val, 10))
	case float64:
		writeNormalizedFloat(buf, val)
	case json.Number:
		if err := writeNormalizedNumber(buf, val); err != nil {
			return err
		}
	case []any:
		buf.WriteByte('[')
		for i, item := range val {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonical(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			kb, err := json.Marshal(k)
			if err != nil {
				return err
			}
			buf.Write(kb)
			buf.WriteByte(':')
			if err := writeCanonical(buf, val[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return err
		}
		buf.Write(b)
	}
	return nil
}

func writeNormalizedNumber(buf *bytes.Buffer, n json.Number) error {
	if i, err := n.Int64(); err == nil {
		buf.WriteString(strconv.FormatInt(i, 10))
		return nil
	}
	f, err := n.Float64()
	if err != nil {
		return err
	}
	writeNormalizedFloat(buf, f)
	return nil
}

func writeNormalizedFloat(buf *bytes.Buffer, f float64) {
	if f == 0 {
		buf.WriteByte('0')
		return
	}
	if i := int64(f); float64(i) == f {
		buf.WriteString(strconv.FormatInt(i, 10))
		return
	}
	buf.WriteString(strconv.FormatFloat(f, 'g', -1, 64))
}
