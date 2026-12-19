# Semantic HNSW: воспроизведение research

Тест находится в `pkg/semantic/index/scalar_baseline_test.go`: для сравнения графов ему нужен доступ к приватным снимкам. Эталонные данные лежат в `benchmarks/scalar-baseline/testdata`.

Из корня репозитория, с двумя исходными компактированными поколениями Wikipedia в `demo/data/semantic`:

```sh
go test ./pkg/semantic/index -run TestResearch -v -count=1 -cpu=1 -timeout=45m \
  -corpus-root="$PWD/demo/data/semantic"
```

`sample-25k` — 25 000 строк, `sample-255k` — 244 014. Для быстрой проверки одного корпуса используйте `-run '^TestResearch$/^sample-25k$'`. Без `-corpus-root` корпусный тест пропускается; при явно указанном пути отсутствие данных — ошибка. Python, overlay и модель не нужны.

В `testdata` только фиксированные запросы (256 × 768 little-endian Float32, сначала 12 исходных, затем 244 дополнительных) и эталоны исходного исследования. Для каждого корпуса тест один раз вычисляет точный Float32 top-20. Затем он строит граф с M=16, efConstruction=128, seed=0 в трёх вариантах: Float32, Int8 из готовых строк и Int8 напрямую из SVEC. Для графа проверяются числа рёбер и SHA-256 с фиксированным FileRef; для поиска — recall@20 и SHA-256 упорядоченных ответов с расстояниями. На малом корпусе в исходном Float32-прогоне не сохранялись хеши, поэтому проверяются рёбра и recall. `null` в эталоне обозначает отсутствие исходного измерения.

Тест выводит длительность Build и p50/p95/p99 поиска (256 прогревочных вызовов, затем 3 × 256 измерений на efSearch). На полном корпусе проверяются efSearch 20/64/96/128/200. Исходный recall@20 при 96/200: Float32 **84,67% / 91,02%**, Int8 **84,79% / 90,29%**.

Побитовый Float32-эталон получен на darwin/arm64 без `GOEXPERIMENT=simd`. С экспериментальным SIMD меняется порядок сложения Float32-скалярных произведений: на полном корпусе совпали граф и recall, но не SHA-256 ответов, включающих расстояния. Для проверки именно SIMD Int8 на поддерживаемой сборке используйте `GOEXPERIMENT=simd` и `-run '^TestResearch$/./^(per-invNorm-x4|stream-int8)$'`.

Для измерения штатного `index.Open` с `Representation: vector.Int8` в отдельном процессе, без Float32-матрицы для exhaustive. Время включает чтение метаданных, квантование SVEC и открытие сохранённого графа без Build:

```sh
GOEXPERIMENT=simd go test ./pkg/semantic/index -run '^$' -bench BenchmarkLoadInt8 \
  -benchtime=1x -benchmem -count=3 -cpu=1 -corpus-root="$PWD/demo/data/semantic"
```

`B/op` — выделенные байты, не RSS. Корпусный тест удерживает точные строки для сравнения и не измеряет пик памяти штатного `index.Open` или время сохранения поколения.
