package stapelobservability

import (
	"os"
	"strconv"
)

func metricsPortFromEnv() string {
	if port := os.Getenv(EnvMetricsPort); port != "" {
		return port
	}
	return defaultMetricsPort
}

func metricsPathFromEnv() string {
	if path := os.Getenv(EnvMetricsPath); path != "" {
		return path
	}
	return defaultMetricsPath
}

func enableOpenMetricsFromEnv() bool {
	enabled, err := strconv.ParseBool(os.Getenv(EnvMetricsOpenMetrics))
	if err != nil {
		return false
	}
	return enabled
}

func nativeHistogramsFromEnv() bool {
	enabled, err := strconv.ParseBool(os.Getenv(EnvMetricsNativeHistograms))
	if err != nil {
		return false
	}
	return enabled
}

func vmHistogramsFromEnv() bool {
	enabled, err := strconv.ParseBool(os.Getenv(EnvMetricsVMHistograms))
	if err != nil {
		return false
	}
	return enabled
}
