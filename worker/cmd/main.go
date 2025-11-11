package cmd

import (
	"scheduler/worker/internal/adapter/app"
	"scheduler/worker/internal/config"
)

func main() {
	// TODO: config
	cfg, err := config.LoadConfig()
	if err != nil {
		panic(err)
	}

	if err := app.Start(cfg); err != nil {
		panic(err)
	}

}
