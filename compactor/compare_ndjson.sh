#!/bin/bash
# Compare two NDJSON files for equality
# Usage: ./compare_ndjson.sh file1.ndjson file2.ndjson

if [ $# -ne 2 ]; then
    echo "Usage: $0 <file1> <file2>"
    exit 1
fi

FILE1="$1"
FILE2="$2"

if [ ! -f "$FILE1" ]; then
    echo "Error: $FILE1 not found"
    exit 1
fi

if [ ! -f "$FILE2" ]; then
    echo "Error: $FILE2 not found"
    exit 1
fi

# Extract JSON lines (skip comments and empty lines), sort by keys for comparison
extract_json() {
    grep -v "^#" "$1" | grep -v "^$" | sed 's/^[[:space:]]*[0-9]*:[[:space:]]*//' | jq -c -S '.' 2>/dev/null | sort
}

TMP1=$(mktemp)
TMP2=$(mktemp)
trap "rm -f $TMP1 $TMP2" EXIT

extract_json "$FILE1" > "$TMP1"
extract_json "$FILE2" > "$TMP2"

LINES1=$(wc -l < "$TMP1" | tr -d ' ')
LINES2=$(wc -l < "$TMP2" | tr -d ' ')
COMMON=$(comm -12 "$TMP1" "$TMP2" | wc -l | tr -d ' ')

echo "========================================"
echo "File 1: $FILE1 ($LINES1 lines)"
echo "File 2: $FILE2 ($LINES2 lines)"
echo "========================================"
echo "Common lines: $COMMON"
echo "Only in file 1: $((LINES1 - COMMON))"
echo "Only in file 2: $((LINES2 - COMMON))"
echo "========================================"

if [ "$LINES1" -eq "$COMMON" ] && [ "$LINES2" -eq "$COMMON" ]; then
    echo "Files are identical!"
    exit 0
fi

echo ""
echo "=== Only in $FILE1 ==="
comm -23 "$TMP1" "$TMP2" | head -50

echo ""
echo "=== Only in $FILE2 ==="
comm -13 "$TMP1" "$TMP2" | head -50
