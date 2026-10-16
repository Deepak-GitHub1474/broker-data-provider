package model

import "strconv"

type Level struct {
	Price  int64
	Qty    int64
	Orders int64
}

type Book struct {
	Bids, Asks [5]Level
}

func AppendBookJSON(b []byte, token string, ts int64, book *Book) []byte {
	b = append(b, `{"token":`...)
	b = strconv.AppendQuote(b, token)
	b = append(b, `,"ts":`...)
	b = strconv.AppendInt(b, ts, 10)
	b = appendSide(append(b, `,"bids":`...), book.Bids[:])
	b = appendSide(append(b, `,"asks":`...), book.Asks[:])
	return append(b, '}')
}

func appendSide(b []byte, levels []Level) []byte {
	b = append(b, '[')
	for i, l := range levels {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, `{"price":`...)
		b = strconv.AppendFloat(b, float64(l.Price)/100, 'f', -1, 64)
		b = append(b, `,"qty":`...)
		b = strconv.AppendInt(b, l.Qty, 10)
		b = append(b, `,"orders":`...)
		b = strconv.AppendInt(b, l.Orders, 10)
		b = append(b, '}')
	}
	return append(b, ']')
}
