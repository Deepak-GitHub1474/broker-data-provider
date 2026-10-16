package broker

import (
	"context"
	"errors"
	"time"

	"broker-data-provider/internal/canonical"
	"broker-data-provider/internal/model"
)

// ref and q are reused by the caller; copy before keeping.
type OnQuote func(ref []byte, q *model.Quote)

type Broker interface {
	Name() string
	Login(ctx context.Context) error
	Instruments(ctx context.Context) ([]canonical.Raw, error)
	Run(ctx context.Context, on OnQuote) error
	History(ctx context.Context, ref, interval string, from, to time.Time) ([]model.Candle, error)
	Subscribe(refs []string)
	Unsubscribe(refs []string)
	Subscribed() int
	Connected() int
}

// ErrBadRequest marks history requests the caller must fix, e.g. an unknown interval.
var ErrBadRequest = errors.New("bad request")
