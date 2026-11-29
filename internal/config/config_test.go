package config

import "testing"

func TestEnv(t *testing.T) {
	t.Setenv("ORDERFLOW_TEST_ENV", "value")
	if Env("ORDERFLOW_TEST_ENV", "fallback") != "value" {
		t.Fatal("env")
	}
	t.Setenv("ORDERFLOW_TEST_ENV", "")
	if Env("ORDERFLOW_TEST_ENV", "fallback") != "fallback" {
		t.Fatal("fallback")
	}
}
