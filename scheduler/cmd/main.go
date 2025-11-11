package main

import (
	"scheduler/scheduler/config"
	"scheduler/scheduler/internal/app"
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
