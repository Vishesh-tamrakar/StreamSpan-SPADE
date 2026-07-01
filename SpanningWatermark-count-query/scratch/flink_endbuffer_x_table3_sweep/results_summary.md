# Progress Minima

| Dataset | Strategy | Runs | Min Drop % | Params for Min Drop % | Min Window Delay | Params for Min Window Delay |
|---|---|---:|---:|---|---:|---|
| v1/X | ADWIN | 18 | 0.015 | Win=100, ∆δ=1, l=0.1, ls=-, le=-, τ=- | 17202.7 | Win=100, ∆δ=0.01, l=1.0, ls=-, le=-, τ=- |
| v1/X | PROPOSED | 54 | 0.212 | Win=1000, ∆δ=0.1, l=-, ls=1.0, le=1.0, τ=0.1 | 1105.6 | Win=100, ∆δ=0.1, l=-, ls=1.0, le=1.0, τ=0.1 |

# Final Average and Minima

| Dataset | Strategy | Runs | Avg Drop % | Min Drop % | Params for Min Drop % | Avg Window Delay | Min Window Delay | Params for Min Window Delay |
|---|---|---:|---:|---:|---|---:|---:|---|
| v1/X | ADWIN | 18 | 0.023 | 0.015 | Win=100, ∆δ=1, l=0.1, ls=-, le=-, τ=- | 18214.4 | 17202.7 | Win=100, ∆δ=0.01, l=1.0, ls=-, le=-, τ=- |
| v1/X | PROPOSED | 54 | 0.229 | 0.212 | Win=1000, ∆δ=0.1, l=-, ls=1.0, le=1.0, τ=0.1 | 2030.9 | 1105.6 | Win=100, ∆δ=0.1, l=-, ls=1.0, le=1.0, τ=0.1 |
