#!/bin/bash
# Small per-slot fairness marker for the next unclaimed runner round.
# This file is sourced by run_one.sh and finish_async.sh.

fair_window_state_path() {
  printf '%s/run/fair-fill-slot%s.pending' "$1" "$2"
}

fair_window_mark_fill() {
  local base="${1:-}"
  local slot="${2:-}"
  local lane="${3:-}"
  [ "$lane" = "fill" ] || return 0
  [ -n "$base" ] && [ -n "$slot" ] || return 1
  local run_dir="$base/run"
  local path tmp
  mkdir -p "$run_dir" || return 1
  path="$(fair_window_state_path "$base" "$slot")"
  tmp="${path}.tmp.$$.${RANDOM:-0}"
  if ! printf '%s\n' "$(date -Is)" >"$tmp"; then
    rm -f -- "$tmp"
    return 1
  fi
  if ! mv -f -- "$tmp" "$path"; then
    rm -f -- "$tmp"
    return 1
  fi
  return 0
}

fair_window_consume_new() {
  local base="${1:-}"
  local slot="${2:-}"
  [ -n "$base" ] && [ -n "$slot" ] || return 1
  local path
  path="$(fair_window_state_path "$base" "$slot")"
  [ -f "$path" ] || return 1
  rm -f -- "$path" || return 1
  return 0
}
