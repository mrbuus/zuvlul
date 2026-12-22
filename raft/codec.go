package raft

import (
	"encoding/binary"
	"errors"
)

// The binary format is shared by the write-ahead log and the wire protocol:
// unsigned varints for numbers, length-prefixed bytes for everything else.

// ErrCorrupt is returned when decoding malformed input.
var ErrCorrupt = errors.New("raft: malformed encoding")

// AppendBytes appends a length-prefixed byte string.
func AppendBytes(b, v []byte) []byte {
	return append(binary.AppendUvarint(b, uint64(len(v))), v...)
}

// Decoder reads the format. After the first error every read returns zero
// values; check Err once at the end.
type Decoder struct {
	buf []byte
	err error
}

// NewDecoder starts decoding b. Byte strings returned later alias b.
func NewDecoder(b []byte) *Decoder { return &Decoder{buf: b} }

// Err returns the first error, or ErrCorrupt if input is left over.
func (d *Decoder) Err() error {
	if d.err == nil && len(d.buf) != 0 {
		return ErrCorrupt
	}
	return d.err
}

// More reports whether undecoded input remains.
func (d *Decoder) More() bool { return d.err == nil && len(d.buf) > 0 }

// Uint reads an unsigned varint.
func (d *Decoder) Uint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.buf)
	if n <= 0 {
		d.err = ErrCorrupt
		return 0
	}
	d.buf = d.buf[n:]
	return v
}

// Byte reads one byte.
func (d *Decoder) Byte() byte {
	if d.err != nil || len(d.buf) == 0 {
		d.err = ErrCorrupt
		return 0
	}
	b := d.buf[0]
	d.buf = d.buf[1:]
	return b
}

// Bytes reads a length-prefixed byte string; an empty one is nil.
func (d *Decoder) Bytes() []byte {
	n := d.Uint()
	if d.err != nil || n > uint64(len(d.buf)) {
		d.err = ErrCorrupt
		return nil
	}
	if n == 0 {
		return nil
	}
	v := d.buf[:n:n]
	d.buf = d.buf[n:]
	return v
}

// count reads a collection size. Each element takes at least one byte, which
// bounds what a hostile message can make us allocate.
func (d *Decoder) count() int {
	n := d.Uint()
	if d.err != nil || n > uint64(len(d.buf)) {
		d.err = ErrCorrupt
		return 0
	}
	return int(n)
}

// EncodeMembers encodes a configuration.
func EncodeMembers(ms []Member) []byte { return appendMembers(nil, ms) }

func appendMembers(b []byte, ms []Member) []byte {
	b = binary.AppendUvarint(b, uint64(len(ms)))
	for _, m := range ms {
		b = binary.AppendUvarint(b, m.ID)
		b = AppendBytes(b, []byte(m.PeerAddr))
		b = AppendBytes(b, []byte(m.ClientAddr))
	}
	return b
}

func (d *Decoder) members() []Member {
	n := d.count()
	var ms []Member
	for i := 0; i < n && d.err == nil; i++ {
		ms = append(ms, Member{ID: d.Uint(), PeerAddr: string(d.Bytes()), ClientAddr: string(d.Bytes())})
	}
	return ms
}

// DecodeMembers reverses EncodeMembers.
func DecodeMembers(b []byte) ([]Member, error) {
	d := NewDecoder(b)
	ms := d.members()
	return ms, d.Err()
}

// AppendEntry appends one encoded entry.
func AppendEntry(b []byte, e Entry) []byte {
	b = binary.AppendUvarint(b, e.Index)
	b = binary.AppendUvarint(b, e.Term)
	b = append(b, byte(e.Type))
	return AppendBytes(b, e.Data)
}

// Entry reads one entry.
func (d *Decoder) Entry() Entry {
	return Entry{Index: d.Uint(), Term: d.Uint(), Type: EntryType(d.Byte()), Data: d.Bytes()}
}

// AppendSnapshot appends an encoded snapshot.
func AppendSnapshot(b []byte, s Snapshot) []byte {
	b = binary.AppendUvarint(b, s.Index)
	b = binary.AppendUvarint(b, s.Term)
	b = appendMembers(b, s.Members)
	return AppendBytes(b, s.Data)
}

// Snapshot reads a snapshot.
func (d *Decoder) Snapshot() Snapshot {
	return Snapshot{Index: d.Uint(), Term: d.Uint(), Members: d.members(), Data: d.Bytes()}
}

// AppendMessage appends an encoded message.
func AppendMessage(b []byte, m Message) []byte {
	var flags byte
	if m.Reject {
		flags |= 1
	}
	if m.Snapshot != nil {
		flags |= 2
	}
	b = append(b, byte(m.Type), flags)
	for _, v := range [...]uint64{m.From, m.To, m.Term, m.Index, m.LogTerm, m.Commit,
		m.HintIndex, m.HintTerm, m.ReadSeq, uint64(len(m.Entries))} {
		b = binary.AppendUvarint(b, v)
	}
	for _, e := range m.Entries {
		b = AppendEntry(b, e)
	}
	if m.Snapshot != nil {
		b = AppendSnapshot(b, *m.Snapshot)
	}
	return b
}

// DecodeMessage reverses AppendMessage and validates the structure, because
// the bytes come from the network. The result aliases b.
func DecodeMessage(b []byte) (Message, error) {
	d := NewDecoder(b)
	m := Message{Type: MessageType(d.Byte())}
	flags := d.Byte()
	for _, p := range [...]*uint64{&m.From, &m.To, &m.Term, &m.Index, &m.LogTerm, &m.Commit,
		&m.HintIndex, &m.HintTerm, &m.ReadSeq} {
		*p = d.Uint()
	}
	n := d.count()
	for i := 0; i < n && d.err == nil; i++ {
		e := d.Entry()
		if e.Index != m.Index+uint64(i)+1 || e.Type > EntryConfig {
			return Message{}, ErrCorrupt
		}
		if e.Type == EntryConfig {
			if _, err := DecodeMembers(e.Data); err != nil {
				return Message{}, err
			}
		}
		m.Entries = append(m.Entries, e)
	}
	m.Reject = flags&1 != 0
	if flags&2 != 0 {
		s := d.Snapshot()
		m.Snapshot = &s
	}
	if m.Type < MsgPreVote || m.Type > MsgSnapshot || flags > 3 {
		return Message{}, ErrCorrupt
	}
	return m, d.Err()
}
