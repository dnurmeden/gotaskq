package config

import (
	"os"
	"strconv"
)

func envStr(key string) string {
	return os.Getenv(key)
}

func envInt(key string) int {
	v := os.Getenv(key)
	if v == "" {
		return -1
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return -1
	}
	return n
}