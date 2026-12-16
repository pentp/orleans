```

BenchmarkDotNet v0.15.6, Windows 11 (10.0.26300.10075)
AMD Ryzen 9 9950X 4.30GHz, 1 CPU, 32 logical and 16 physical cores
.NET SDK 11.0.101
  [Host] : .NET 11.0.1 (11.0.1, 11.0.126.57004), X64 RyuJIT x86-64-v4

Job=InProcess  Toolchain=InProcessEmitToolchain  

```
| Method    | Mean     | Error    | StdDev   | Allocated |
|---------- |---------:|---------:|---------:|----------:|
| Serialize | 60.25 ns | 0.160 ns | 0.150 ns |         - |
