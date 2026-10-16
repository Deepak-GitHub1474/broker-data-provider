package broker

import (
	"context"

	"broker-data-provider/internal/model"
)

// ref and q are reused by the caller; copy before keeping.
type OnQuote func(ref []byte, q *model.Quote)

type Broker interface {
	Name() string
	Login(ctx context.Context) error
	Instruments(ctx context.Context) ([]model.Listing, error)
	Run(ctx context.Context, on OnQuote) error
	Subscribe(refs []string)
	Unsubscribe(refs []string)
	Subscribed() int
	Connected() int
}
