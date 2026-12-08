package main

import (
	"in-memory-key-value-db/internal/bootstrap"
)

func main() {
	bootstrap.NewDB().Run()
}
