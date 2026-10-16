package model

import (
	"strconv"
	"strings"
)

const (
	Index  = "IDX"
	Equity = "EQ"
	Future = "FUT"
	Option = "OPT"
)

type Instrument struct {
	Token      string  `json:"token"`
	Exchange   string  `json:"exchange"`
	Kind       string  `json:"kind"`
	Underlying string  `json:"underlying"`
	Symbol     string  `json:"symbol"`
	Expiry     string  `json:"expiry,omitempty"`
	Strike     float64 `json:"strike,omitempty"`
	OptionType string  `json:"option_type,omitempty"`
	LotSize    int     `json:"lot_size"`
	TickSize   float64 `json:"tick_size"`
}

type Listing struct {
	Instrument
	Ref string
}

func TokenOf(exchange, kind, underlying, expiry string, strike float64, optionType string) string {
	parts := []string{exchange, kind, underlying}
	if expiry != "" {
		parts = append(parts, strings.ReplaceAll(expiry, "-", ""))
	}
	if kind == Option {
		parts = append(parts, strconv.FormatFloat(strike, 'f', -1, 64), optionType)
	}
	return strings.Join(parts, ":")
}

func SubjectName(underlying string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case ' ', '.', '*', '>':
			return -1
		}
		return r
	}, underlying)
}
