# Experimental Scale-Uniform Quantization (SUQ) Watermarking

This folder archives the experimental SUQ (Scale-Uniform Quantization) watermark generation prototype and its regression tests.

## Contents
1. `RmsdSuqWatermarkGenerator.java`: Experimental watermark generator implementing quantile-anchored active-START tracking (`rmsdSuq` in `[0, 1]`) as an alternative to the conservative `SUmin` barrier.
2. `CurrentCanonicalSuqDifferentialTest.java`: Differential test harness validating SUQ watermark progression against baseline generators.
3. `CurrentCanonicalSuqFactoryIsolationTest.java`: Isolation tests verifying strategy factory binding for SUQ variants.
4. `CurrentCanonicalSuqQuantileTest.java`: Deterministic unit tests for the running active-START quantile estimation algorithm.

## Status
- This variant is strictly experimental and separate from the primary SPADE and ADWIN production pipelines.
- Preserved here for future exploration of quantile-anchored span tracking.
