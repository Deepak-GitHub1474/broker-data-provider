package model

import "strconv"

type Field uint8

const (
	LTP Field = iota
	LTQ
	ATP
	Volume
	Open
	High
	Low
	PrevClose
	OI
	PrevOI
	Bid
	BidQty
	Ask
	AskQty
	TotalBuyQty
	TotalSellQty
	UpperCircuit
	LowerCircuit
	High52w
	Low52w
	NumFields
)

var fieldNames = [NumFields]string{
	"ltp", "ltq", "atp", "volume", "open", "high", "low", "prev_close", "oi", "prev_oi",
	"bid", "bid_qty", "ask", "ask_qty", "total_buy_qty", "total_sell_qty",
	"upper_circuit", "lower_circuit", "high_52w", "low_52w",
}

var isPrice = [NumFields]bool{
	LTP: true, ATP: true, Open: true, High: true, Low: true, PrevClose: true,
	Bid: true, Ask: true, UpperCircuit: true, LowerCircuit: true, High52w: true, Low52w: true,
}

type Mask uint32

const AllFields Mask = 1<<NumFields - 1

func (m Mask) Has(f Field) bool { return m&(1<<f) != 0 }

// Prices are in paise so change checks are exact.
type Quote struct {
	TS   int64
	V    [NumFields]int64
	Book *Book // best 5 each side, only on the incoming update
	Have Mask
}

func (q *Quote) Set(f Field, v int64) {
	q.V[f] = v
	q.Have |= 1 << f
}

func (q *Quote) Merge(u *Quote) Mask {
	var changed Mask
	for f := Field(0); f < NumFields; f++ {
		if u.Have.Has(f) && q.V[f] != u.V[f] {
			q.V[f] = u.V[f]
			changed |= 1 << f
		}
	}
	q.Have |= u.Have
	if u.TS > q.TS {
		q.TS = u.TS
	}
	return changed
}

func AppendJSON(b []byte, token string, q *Quote, m Mask) []byte {
	b = append(b, `{"token":`...)
	b = strconv.AppendQuote(b, token)
	b = append(b, `,"ts":`...)
	b = strconv.AppendInt(b, q.TS, 10)
	for f := Field(0); f < NumFields; f++ {
		if !m.Has(f) {
			continue
		}
		b = append(b, ',', '"')
		b = append(b, fieldNames[f]...)
		b = append(b, '"', ':')
		if isPrice[f] {
			b = strconv.AppendFloat(b, float64(q.V[f])/100, 'f', -1, 64)
		} else {
			b = strconv.AppendInt(b, q.V[f], 10)
		}
	}
	return append(b, '}')
}
