package main

import (
	"encoding/binary"
	"errors"
)

// Entry is a docker LogEntry (moby/api/types/plugins/logdriver). Slices alias the source buffer.
type Entry struct {
	Stderr  bool
	Time    int64
	Line    []byte
	Partial bool
	Last    bool
	ID      []byte
	Ordinal int32
}

var errProto = errors.New("malformed log entry")

func decodeEntry(b []byte, e *Entry) error {
	*e = Entry{}
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		if n <= 0 {
			return errProto
		}
		b = b[n:]
		field, wire := tag>>3, tag&7
		switch wire {
		case 0:
			v, n := binary.Uvarint(b)
			if n <= 0 {
				return errProto
			}
			b = b[n:]
			switch field {
			case 2:
				e.Time = int64(v)
			case 4:
				e.Partial = v != 0
			}
		case 2:
			l, n := binary.Uvarint(b)
			if n <= 0 || uint64(len(b)-n) < l {
				return errProto
			}
			data := b[n : n+int(l)]
			b = b[n+int(l):]
			switch field {
			case 1:
				e.Stderr = string(data) == "stderr"
			case 3:
				e.Line = data
			case 5:
				if err := decodePartial(data, e); err != nil {
					return err
				}
			}
		case 1:
			if len(b) < 8 {
				return errProto
			}
			b = b[8:]
		case 5:
			if len(b) < 4 {
				return errProto
			}
			b = b[4:]
		default:
			return errProto
		}
	}
	return nil
}

func decodePartial(b []byte, e *Entry) error {
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		if n <= 0 {
			return errProto
		}
		b = b[n:]
		field, wire := tag>>3, tag&7
		switch wire {
		case 0:
			v, n := binary.Uvarint(b)
			if n <= 0 {
				return errProto
			}
			b = b[n:]
			switch field {
			case 1:
				e.Last = v != 0
			case 3:
				e.Ordinal = int32(v)
			}
		case 2:
			l, n := binary.Uvarint(b)
			if n <= 0 || uint64(len(b)-n) < l {
				return errProto
			}
			if field == 2 {
				e.ID = b[n : n+int(l)]
			}
			b = b[n+int(l):]
		default:
			return errProto
		}
	}
	return nil
}

// appendFrame appends e as a 4-byte big-endian length followed by the protobuf body.
// With newline, a completed line gets "\n" appended: the daemon expects drivers to supply it on read.
func appendFrame(dst []byte, e *Entry, newline bool) []byte {
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0)

	src := "stdout"
	if e.Stderr {
		src = "stderr"
	}
	dst = append(dst, 0x0a, byte(len(src)))
	dst = append(dst, src...)
	if e.Time != 0 {
		dst = append(dst, 0x10)
		dst = binary.AppendUvarint(dst, uint64(e.Time))
	}
	nl := newline && (!e.Partial || e.Last)
	n := len(e.Line)
	if nl {
		n++
	}
	if n > 0 {
		dst = append(dst, 0x1a)
		dst = binary.AppendUvarint(dst, uint64(n))
		dst = append(dst, e.Line...)
		if nl {
			dst = append(dst, '\n')
		}
	}
	if e.Partial {
		dst = append(dst, 0x20, 1)
		var meta [16 + 255]byte
		m := meta[:0]
		if e.Last {
			m = append(m, 0x08, 1)
		}
		if len(e.ID) > 0 {
			m = append(m, 0x12, byte(len(e.ID)))
			m = append(m, e.ID...)
		}
		if e.Ordinal != 0 {
			m = append(m, 0x18)
			m = binary.AppendUvarint(m, uint64(int64(e.Ordinal)))
		}
		dst = append(dst, 0x2a, byte(len(m)))
		dst = append(dst, m...)
	}
	binary.BigEndian.PutUint32(dst[start:], uint32(len(dst)-start-4))
	return dst
}
