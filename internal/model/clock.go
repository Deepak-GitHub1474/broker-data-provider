package model

import "time"

// IST is fixed so dates are right even where the container clock is UTC.
var IST = time.FixedZone("IST", 5*3600+1800)

func Today() string { return time.Now().In(IST).Format(time.DateOnly) }
