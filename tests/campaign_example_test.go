package tests

import (
	"fmt"

	"github.com/TriNguyen52/Go_VSR/internal/campaign"
)

func Example_campaignRun() {
	config := campaign.Default(7)
	config.Operations = 1
	config.FaultUntil = 0

	trace, err := campaign.Run(config, campaign.Build{})
	if err != nil {
		panic(err)
	}
	fmt.Println(trace.Result.Completed)
	// Output: 1
}
