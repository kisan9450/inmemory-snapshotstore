# Quick Start — In-Memory Snapshot Store

### Build
```text
./gradlew clean build
```

### Run demo
```text
./gradlew -q run -PmainClass=com.inmemory.snapshotstore.SnapshotStoreDemo
```

(If you don't have a run task, produce a fat jar)
```text
./gradlew fatJar
java -jar build/libs/inmemory-snapshotstore-all.jar
```


### Run tests
```text
./gradlew test
```


### What to look for in logs
- `beginBatch`: new batch created
- `uploadChunk`: chunk accepted
- `finalizeBatch: published`: commit success and version number
- `Fallback publish`: indicates hot-shard lock-based publish taken
