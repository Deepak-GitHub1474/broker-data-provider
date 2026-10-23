package upstox

import (
	"encoding/binary"
	"errors"
	"math"
)

// pb reads the protobuf wire format, which is all the Upstox feed needs; field numbers
// come from Upstox's MarketDataFeedV3.proto.
type pb struct {
	b   []byte
	err error
}

const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
	wireFixed32 = 5
)

var errPB = errors.New("malformed protobuf")

// next returns the next field number and wire type, or false at the end or on an error.
func (p *pb) next() (int, int, bool) {
	if p.err != nil || len(p.b) == 0 {
		return 0, 0, false
	}
	key := p.varint()
	if p.err != nil {
		return 0, 0, false
	}
	return int(key >> 3), int(key & 7), true
}

func (p *pb) varint() uint64 {
	v, n := binary.Uvarint(p.b)
	if n <= 0 {
		p.err = errPB
		return 0
	}
	p.b = p.b[n:]
	return v
}

func (p *pb) int64() int64 { return int64(p.varint()) }

func (p *pb) double() float64 {
	if len(p.b) < 8 {
		p.err = errPB
		return 0
	}
	v := math.Float64frombits(binary.LittleEndian.Uint64(p.b))
	p.b = p.b[8:]
	return v
}

func (p *pb) bytes() []byte {
	n := p.varint()
	if p.err != nil || n > uint64(len(p.b)) {
		p.err = errPB
		return nil
	}
	v := p.b[:n]
	p.b = p.b[n:]
	return v
}

func (p *pb) skip(wire int) {
	switch wire {
	case wireVarint:
		p.varint()
	case wireFixed64:
		if len(p.b) < 8 {
			p.err = errPB
			return
		}
		p.b = p.b[8:]
	case wireBytes:
		p.bytes()
	case wireFixed32:
		if len(p.b) < 4 {
			p.err = errPB
			return
		}
		p.b = p.b[4:]
	default:
		p.err = errPB
	}
}
