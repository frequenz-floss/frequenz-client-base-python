# Frequenz Client Base Library Release Notes

## Summary

This release makes stream error logs easier to read by keeping each error on a single line.

## Bug Fixes

- `GrpcStreamBroadcaster` now logs stream errors on a single line, leaving out the debug string when it only repeats the code and details.
