set shell := ["bash", "-euo", "pipefail", "-c"]

default:
  @just --list

build:
  bun run build

check:
  bunx tsc --noEmit
  bun run build
  bun test

benchmark runtime="all" filter="":
  #!/usr/bin/env bash
  set -euo pipefail
  bun run scripts/fetch-datasets.ts
  bun run build >/dev/null

  run_ram_probes() {
    local rt="$1"
    local flt="$2"
    local cmd=()
    if [[ "$rt" == "bun" ]]; then
      cmd=(bun run scripts/ram-probe.ts)
    else
      cmd=(node --expose-gc scripts/ram-probe.ts)
    fi

    local inmem_files=(iris.csv iris.tsv titanic.csv titanic.tsv diamonds.csv diamonds.tsv customers-100000.csv customers-100000.tsv)
    local all_libs=(csvjs-str csvjs-wasm papa d3 stdcsv csvparser neatcsv csvsync fastcsv)
    local stream_libs=(csvjs-wasm csvjs-str papa d3 stdcsv csvparser neatcsv csvsync fastcsv)
    local stream10m_libs=(csvjs-wasm csvjs-str papa stdcsv csvparser csvsync fastcsv)

    echo ""
    echo "=== RAM probes ($rt) ==="
    for f in "${inmem_files[@]}"; do
      if [[ -n "$flt" && "${f,,}" != *"${flt,,}"* ]]; then continue; fi
      for lib in "${all_libs[@]}"; do
        "${cmd[@]}" "$f" "$lib"
      done
    done

    if [[ -z "$flt" || "1m" == *"${flt,,}"* || "customers-1000000.csv" == *"${flt,,}"* ]]; then
      for lib in "${stream_libs[@]}"; do
        "${cmd[@]}" customers-1000000.csv "$lib" --stream --samples 6 --warmups 1
      done
    fi

    if [[ -z "$flt" || "10m" == *"${flt,,}"* || "customers-10000000.csv" == *"${flt,,}"* ]]; then
      for lib in "${stream10m_libs[@]}"; do
        "${cmd[@]}" customers-10000000.csv "$lib" --stream --samples 3 --warmups 1
      done
    fi
  }

  run_bun() {
    bun run scripts/run-bench.ts {{filter}}
    run_ram_probes bun "{{filter}}"
  }

  run_node() {
    node scripts/run-bench.ts {{filter}}
    run_ram_probes node "{{filter}}"
  }

  run_chrome() {
    bun run scripts/bench-browser.ts
  }

  case "{{runtime}}" in
    bun)
      run_bun
      ;;
    node)
      run_node
      ;;
    chrome)
      run_chrome
      ;;
    all)
      run_bun
      echo ""
      run_node
      echo ""
      run_chrome
      ;;
    *)
      echo "Usage: just benchmark <bun|node|chrome|all> [filter]" >&2
      exit 1
      ;;
  esac
