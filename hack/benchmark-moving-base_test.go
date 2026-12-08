// Copyright 2026 NVIDIA CORPORATION
// SPDX-License-Identifier: Apache-2.0

package benchmark

import (
	"testing"
	"time"
)

func BenchmarkMovingBase(b *testing.B) {
	for b.Loop() {
		time.Sleep(20 * time.Millisecond)
	}
}
