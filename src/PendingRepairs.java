import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

final class PendingRepairs {
    private final Map<Integer, NavigableMap<Integer, Integer>> files = new LinkedHashMap<>();

    void add(int fileId, int start, int end) {
        NavigableMap<Integer, Integer> ranges = files.computeIfAbsent(fileId, ignored -> new TreeMap<>());

        // Merge any touching or overlapping half-open ranges
        Map.Entry<Integer, Integer> left = ranges.floorEntry(start);
        if (left != null && left.getValue() >= start) {
            start = left.getKey();
            end = Math.max(end, left.getValue());
            ranges.remove(start);
        }
        Map.Entry<Integer, Integer> right = ranges.ceilingEntry(start);
        while (right != null && right.getKey() <= end) {
            end = Math.max(end, right.getValue());
            ranges.remove(right.getKey());
            right = ranges.ceilingEntry(start);
        }
        ranges.put(start, end);
    }

    boolean isEmpty() {
        return files.isEmpty();
    }

    int nextFile() {
        return files.keySet().iterator().next();
    }

    int takeChunk(int fileId) {
        NavigableMap<Integer, Integer> ranges = files.get(fileId);
        if (ranges == null) {
            return -1;
        }

        Map.Entry<Integer, Integer> range = ranges.pollFirstEntry();
        int sequence = range.getKey();
        int end = range.getValue();
        if (sequence + 1 < end) {
            ranges.put(sequence + 1, end);
        }
        if (ranges.isEmpty()) {
            files.remove(fileId);
        }
        return sequence;
    }

    // Give other files a turn after each burst
    void rotate(int fileId) {
        NavigableMap<Integer, Integer> ranges = files.remove(fileId);
        if (ranges != null) {
            files.put(fileId, ranges);
        }
    }
}
