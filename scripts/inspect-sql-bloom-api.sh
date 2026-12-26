#!/bin/sh
set -eu

rg -n -C 5 'type BloomFilter|NewBloomFilter|AddJSONString|ContainsJSONString|MayContain' hat/hatDataStructure hat
