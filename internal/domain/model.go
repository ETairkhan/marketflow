package domain

import (
	"context"
	"time"
)

type PriceUpdate struct {
	Exchange  string
	Pair      string
	Price     float64
	Timestamp time.Time
}

type Aggregate struct {
	Pair         string
	Exchange     string
	Timestamp    time.Time
	AveragePrice float64
	MinPrice     float64
	MaxPrice     float64
}

type Exchange interface {
	FetchPrices(ctx context.Context, priceChan chan<- PriceUpdate)
}
