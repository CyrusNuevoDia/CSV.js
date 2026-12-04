set shell := ["bash", "-euo", "pipefail", "-c"]

default:
  @just --list

build:
  bun run build

check:
  bunx tsc --noEmit
  bun run build
  bun test

benchmark runtime="all" *args="":
  #!/usr/bin/env bash
  set -euo pipefail
  bun run scripts/benchmark/datasets.ts
  bun run build >/dev/null

  # Parse optional args: [filter] [--lib a,b,c|*]
  LIB_FILTER="supacsv"
  FLT=""
  ARGS=({{args}})
  i=0
  while [[ $i -lt ${#ARGS[@]} ]]; do
    a="${ARGS[$i]}"
    if [[ "$a" == "--lib" && $((i + 1)) -lt ${#ARGS[@]} ]]; then
      i=$((i + 1))
      LIB_FILTER="${ARGS[$i]}"
    elif [[ "$a" == --lib=* ]]; then
      LIB_FILTER="${a#--lib=}"
    elif [[ "$a" != -* && -z "$FLT" ]]; then
      FLT="$a"
    fi
    i=$((i + 1))
  done

  lib_enabled() {
    local candidate="$1"
    if [[ "$LIB_FILTER" == "*" || "${LIB_FILTER,,}" == "all" ]]; then return 0; fi
    local IFS=","
    for item in $LIB_FILTER; do
      local norm="${item,,}"
      case "$norm" in
        csvjs|csvjs-wasm|csvjs-str) norm="supacsv" ;;
        papaparse) norm="papa" ;;
        d3-dsv) norm="d3" ;;
        @std/csv) norm="stdcsv" ;;
        csv) norm="csvsync" ;;
        fast-csv) norm="fastcsv" ;;
        csv-parser) norm="csvparser" ;;
        neat-csv) norm="neatcsv" ;;
        nodejs-polars) norm="polars" ;;
      esac
      if [[ "$norm" == "$candidate" ]]; then return 0; fi
    done
    return 1
  }

  run_ram_probes() {
    local rt="$1"
    local include_10m="$2"
    local runner=""
    if [[ "$rt" == "bun" ]]; then
      runner="bun run scripts/benchmark/ram.ts"
    else
      runner="node --expose-gc scripts/benchmark/ram.ts"
    fi

    local inmem_files=(iris.csv titanic.csv diamonds.csv diamonds.tsv customers-100000.csv customers-100000.tsv)
    local encode_files=(iris.csv titanic.csv diamonds.csv customers-100000.csv)
    local all_libs=(supacsv papa d3 stdcsv csvparser neatcsv csvsync fastcsv polars)
    local encode_libs=(supacsv papa d3 stdcsv csvsync fastcsv polars)
    local stream_libs=(supacsv papa d3 stdcsv csvparser neatcsv csvsync fastcsv)
    local stream10m_libs=(supacsv papa stdcsv csvparser csvsync fastcsv)

    echo ""
    echo "=== RAM probes ($rt) ==="

    # Non-timed in-memory & encode RSS probes run with bounded parallelism (-P 6)
    local jobs=()
    for f in "${inmem_files[@]}"; do
      if [[ -n "$FLT" && "${f,,}" != *"${FLT,,}"* ]]; then continue; fi
      for lib in "${all_libs[@]}"; do
        if lib_enabled "$lib"; then
          jobs+=("$f $lib")
        fi
      done
    done
    for f in "${encode_files[@]}"; do
      if [[ -n "$FLT" && "${f,,}" != *"${FLT,,}"* && "encode" != *"${FLT,,}"* ]]; then continue; fi
      for lib in "${encode_libs[@]}"; do
        if lib_enabled "$lib"; then
          jobs+=("$f $lib --encode")
        fi
      done
    done
    if [[ ${#jobs[@]} -gt 0 ]]; then
      printf '%s\n' "${jobs[@]}" | xargs -P 6 -I {} bash -c "$runner {}"
    fi

    # Timed streaming probes run strictly sequentially with adaptive sample counts
    if [[ -z "$FLT" || "1m" == *"${FLT,,}"* || "customers-1000000.csv" == *"${FLT,,}"* ]]; then
      for lib in "${stream_libs[@]}"; do
        if lib_enabled "$lib"; then
          $runner customers-1000000.csv "$lib" --stream --adaptive
        fi
      done
    fi

    if [[ "$include_10m" == "1" ]] && [[ -z "$FLT" || "10m" == *"${FLT,,}"* || "customers-10000000.csv" == *"${FLT,,}"* ]]; then
      for lib in "${stream10m_libs[@]}"; do
        if lib_enabled "$lib"; then
          $runner customers-10000000.csv "$lib" --stream --adaptive
        fi
      done
    fi
  }

  run_bun() {
    local include_10m="$1"
    local bench_args=(--lib "$LIB_FILTER")
    [[ -n "$FLT" ]] && bench_args+=("$FLT")
    bun run scripts/benchmark/speed.ts "${bench_args[@]}"
    run_ram_probes bun "$include_10m"
  }

  run_node() {
    local include_10m="$1"
    local bench_args=(--lib "$LIB_FILTER")
    [[ -n "$FLT" ]] && bench_args+=("$FLT")
    node scripts/benchmark/speed.ts "${bench_args[@]}"
    run_ram_probes node "$include_10m"
  }

  run_chrome() {
    bun run scripts/benchmark/browser.ts --lib "$LIB_FILTER"
    bun run scripts/benchmark/browser.ts --encode --lib "$LIB_FILTER"
  }

  case "{{runtime}}" in
    bun)
      run_bun 1
      ;;
    node)
      run_node 1
      ;;
    chrome)
      run_chrome
      ;;
    all)
      run_bun 1
      echo ""
      run_node 1
      echo ""
      run_chrome
      ;;
    *)
      echo "Usage: just benchmark <bun|node|chrome|all> [filter] [--lib a,b,c|*]" >&2
      exit 1
      ;;
  esac
