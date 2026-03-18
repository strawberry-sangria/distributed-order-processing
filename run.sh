#!/bin/bash

for i in 1 2 3; do
    curl -X POST http://localhost:500$i/start &
done
wait