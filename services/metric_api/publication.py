"""Plan inclusive daily ranges without crossing a Delta publication boundary."""
import json
from datetime import timedelta


def plan(start, end, inputs, publications, requested, allow_provisional):
    if allow_provisional:
        return [(start, end, requested)]
    ranges = []
    for i in range((end - start).days + 1):
        day = start + timedelta(days=i)
        record = publications.get(day)
        if not record:
            raise ValueError(f"No approved publication for {day}")
        versions = json.loads(record[0])
        if (not isinstance(versions, dict) or set(versions) != inputs or not versions or
                any(type(v) is not int or v < 0 for v in versions.values())):
            raise ValueError(f"Invalid publication for {day}")
        if requested and requested != versions:
            raise ValueError(f"Replay differs from approved publication for {day}")
        if ranges and ranges[-1][2] == versions:
            ranges[-1] = (ranges[-1][0], day, versions)
        else:
            ranges.append((day, day, versions))
    return ranges
