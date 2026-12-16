# Changelog

### [0.10.2] - [2026-12-16]
- Pin `org.apache.commons/commons-lang3` 3.18.0 for the Dependabot alert on versions below 3.18.0. `tools.deps` already loaded 3.18.0 through `avro`, but the Maven pom graph resolved 3.14.0 through `commons-compress` 1.26.1 (`kafka-avro-serializer`). Remove the pin once that path ships 3.18.0 or later. [#401](https://github.com/FundingCircle/jackdaw/pull/401)
- Submit the `deps.edn` dependencies to the GitHub dependency graph on pushes to `master`, so Dependabot can raise vulnerability alerts for them. CI only; no change to the published jar. [#400](https://github.com/FundingCircle/jackdaw/pull/400)
- Pin `org.json/json` 20261213 to clear CVE-2026-59171 (unbounded numeric parsing in `JSONTokener`). Confluent 8.4.1 pulls in 20250107 via `everit-json-schema` 1.14.6 for the JSON Schema serde; neither upstream has bumped it yet. Remove the pin once one does.
- Dev/test bumps: `clojure` 1.12.8, `aleph` 0.9.13, `clj-kondo` 2026.12.07. Examples updated to match.

### [0.10.1] - [2026-11-20]
- **Kafka 4.4 / Confluent Platform 8.4.** Upgraded `org.apache.kafka` to 4.4.0 and the Confluent serializers/schema-registry client to 8.4.1. Pins `lz4-java` 1.11.4, `snappy-java` 1.1.10.12 and `guava` 33.7.2-jre to clear CVEs that those releases still ship transitively; remove the pins once Kafka 4.4.1 and the next Confluent 8.4 patch are out. Also bumps `jsonista` 1.0.2, `core.cache` 1.2.999 and `tools.logging` 1.3.2. Test deps move from `kafka-clients$test` to `kafka-clients$test-fixtures` (where `MockAdminClient` now lives) and add `logback-classic` 1.6.8, since the 1.2.3 pulled in by `io.aviso/logging` does not bind to slf4j 2 and test logging was a no-op. Docker test stack and examples updated to match. [#398](https://github.com/FundingCircle/jackdaw/pull/398)
- Publish `aleph` as a `test`-scope dependency in the pom again. The `deps.edn`/`tools.build` migration in 0.10.0 dropped it from the published pom entirely (it only lived in the `:dev`/`:test` aliases), which broke cljdoc's API doc generation: `jackdaw.test.fixtures`/`jackdaw.test.transports.rest-proxy` require `aleph.http` at compile time, and cljdoc's analyzer resolves the published pom's own dependencies to build its classpath. Restores the shape `aleph` had in pre-0.10.0 poms, so it's still not pulled in transitively for consumers (see `examples/word-count/deps.edn`).
- Improved `mangle` and `unmangle` performance in the avro serde

### [0.10.0] - [2026-09-17]
- `jackdaw.admin/topics-ready?` now returns `false` when a topic does not exist, instead of throwing an `UnknownTopicOrPartitionException`. Errors unrelated to the topic being unavailable are still propagated.
- **Kafka 4.x / Confluent Platform 8.x support.** Upgraded `org.apache.kafka` to 4.3.1 and the Confluent serializers/schema-registry client to 8.3.1. Adapts to the removal of `KStream.branch`/`through`/`transform*` (now built on `split`/`process`/`processValues`), `StreamPartitioner.partition` -> `partitions`, `AdminClient.alterConfigs` -> `incrementalAlterConfigs`, `Duration`-only `Consumer.poll`, the new `StreamsUncaughtExceptionHandler`, and the relocated `org.apache.kafka.tools.StreamsResetter`. The Docker test stack now runs Kafka 4.x in KRaft mode (no ZooKeeper). Closes [#378](https://github.com/FundingCircle/jackdaw/issues/378). [#384](https://github.com/FundingCircle/jackdaw/pull/384)
- **Migrated build tooling from Leiningen to `deps.edn`/`tools.build`.** Replaced `project.clj` with `deps.edn` + `build.clj`; example projects and CI updated accordingly. [#384](https://github.com/FundingCircle/jackdaw/pull/384)
- **Breaking:** `transform`/`transform-values` (and their flat variants) no longer accept the deprecated `Transformer`/`ValueTransformer` types, which Kafka 4.x can no longer supply a processor context to. Supplier fns must return a `Processor`/`FixedKeyProcessor` (e.g. via `transformer-with-ctx` / `value-transformer-with-ctx`); supplying the old types now throws a clear error. [#384](https://github.com/FundingCircle/jackdaw/pull/384)
- **Breaking:** `flat-transform`/`flat-transform-values` no longer flatten a returned collection into multiple output records. Under the `Processor`/`FixedKeyProcessor` API the output stream is formed by whatever the processor forwards via its context (`.forward`), so emitting zero, one, or many records per input is now the caller's responsibility. Code that previously relied on returning a sequence to fan out will silently produce a single record until updated to call `.forward` per output record. [#384](https://github.com/FundingCircle/jackdaw/pull/384)

### [0.9.12] - [2023-12-05]
- Support for Foreign Key joins [#365](https://github.com/FundingCircle/jackdaw/pull/365) (Issue [#364])
- add manifold and keep aleph in dev dependencies [#360](https://github.com/FundingCircle/jackdaw/pull/360). Users of test-machine will have to add aleph to the test deps in their app.

### [0.9.11] - [2023-04-25]
- v0.9.10 introduced some reflection warnings. Whilst harmless seeing `.deleteTopics` appear in your logs at app startup is a little unsettling. [#358](https://github.com/FundingCircle/jackdaw/pull/358)
- fix to re-introduce correct handling of timestamped consumer records. Broke test asserting windowed results. [#356](https://github.com/FundingCircle/jackdaw/pull/356)

### [0.9.10] - [2023-04-03]

- Kafka 3.x series compatibility. Specifically 3.3.2 with this release (including native support for Arm macs) (https://github.com/FundingCircle/jackdaw/pull/353,  https://github.com/FundingCircle/jackdaw/pull/355)

### [0.9.9] - [2023-01-30]

- Fix JSON_SR serde to correctly "Clojurize" deeply nested maps

### [0.9.8] - [2022-10-18]

- Trivial release to fix release tagging issue

### [0.9.7] - [2022-10-17]

- Trivial release to fix API publishing in cljdocs
- Fix project.edn repo typo

### [0.9.6] - [2022-08-01]

- Add clj-kondo and fix all lint warnings and errors [#323](https://github.com/FundingCircle/jackdaw/pull/323)
- Allow Kafka Schema registry library to create a client rather than do it in Jackdaw (this allows security properties to be recognised) [#330](https://github.com/FundingCircle/jackdaw/pull/330)

### [0.9.5] - [2022-05-26]

* Move away from deprecated class ConsumerRecordFactory (to prepare migration to Kafka Streams 3.2.0)

### [0.9.4] - [2022-05-23]

* More verbose avro serialization exception errors

### [0.9.3] - [2021-11-24]

* Move libraries overrides back to dependencies.

### [0.9.2] - [2021-11-23]

* Fixed CVE-2021-37137, CVE-2021-37136 and CVE-2021-36090.

### [0.9.1] - [2021-11-19]

* Fixed Circle CI build process.

### [0.9.0] 

This version has been tagged in the repo but unreleased due to the broken build process.

* Drop clj-time dependency.
* Added confluent schema registry support for JSON Schema.
* Removed dependency on deprecated `org.apache.kafka.streams.kstream.Serialized` class.
* Added simple helpers in lambdas for using transformers more easily in a stream. [#305](https://github.com/FundingCircle/jackdaw/pull/305)
* Added the `flatTransform` and `flatTransfromValues` calls to the core streams interface. [#305](https://github.com/FundingCircle/jackdaw/pull/305)
* Aded a helper function to add KV state stores to a streams builder. [#305](https://github.com/FundingCircle/jackdaw/pull/305)
* Add KStream-KTable inner join.

## [0.8.0] - [2021-05-13]
* Update Kafka to 2.8.0 (confluent 6.1.1) [#292](https://github.com/FundingCircle/jackdaw/pull/292)
* Improve test-machine documentation [#287](https://github.com/FundingCircle/jackdaw/pull/287)
* Fix CI pipeline: add -repo to repo cache names to not match with deps cache [#288](https://github.com/FundingCircle/jackdaw/pull/288)
* Remove codecov [#289](https://github.com/FundingCircle/jackdaw/pull/289)

## [0.7.10] - [2021-04-14]
* Bump netty related packages to latest version (related to changes in `0.7.8` which fixes CVEs).

## [0.7.8] - [2021-03-01]
* Override the netty version pulled by Aleph with one which fixes https://nvd.nist.gov/vuln/detail/CVE-2020-11612 [#261](https://github.com/FundingCircle/jackdaw/pull/261)
* Restore the test fixture namespace [#266](https://github.com/FundingCircle/jackdaw/pull/266)

## [0.7.7] - [2021-02-09]

* Allow map with keyword keys in streams constructor.

### Added

* Added serializer properties when creating an avro serializer

* Exposed deserializer and serializer properties in the serde-resolver.

## [0.7.6] - [2021-07-16]

### Added

* Added support for kafka message headers to Test Machine

## [0.7.5] - [2020-07-02] 

### Fixed

* Replaced deprecated methods in avro.clj  with supported methods.

## [0.7.4] - [2020-04-23]

### Fixed

* Fix `ktable` constructor to use supplied `store-name` 


* Bump `clj-uuid` version to `0.1.9`

* Minor update to fix harmless but distracting reflection warnings

## [0.7.3] - [2020-04-08]

### Added

 * Allow avro deserializaton via the resolver without a local copy of the schema

 * Start formalizing test-machine commands with fspec'd functions

### Fixed

 * Moved dependency on kafka_2.11 into the dev profile

## [0.7.2] - [2020-02-07]

### Fixed

* Fixed bug in Avro deserialisation, when handling a union of enum types

## [0.7.1] - [2020-02-06]

### Added

 * as-edn/as-json functions to convert between representations of avro

### Fixed

 * Fixed bug in `map->ProducerRecord`
 * Allow nullable `partition` and `timestamp` in `->ProducerRecord` (previously threw NPE)
 * Fixed union type serialisation when members have similar fields

## [0.7.0] - [2019-12-19]

### Added

 * Fressian Serde via clojure.data.fressian #209
 * Clearer error from the command runner #214
 * Documentation about Jackdaw Admin API #211
 * Upgraded in #217:
   * Kafka client version to 2.3.1: https://kafka.apache.org/23/documentation.html#upgrade_230_notable
   * Confluent Platform components version to 5.3.1: https://docs.confluent.io/5.3.1/release-notes/index.html#cp-5-3-1-release-notes
 * Added functions to simplify querying the test machine journal (#215)

## [0.6.9] - [2019-10-16]

### Added

 * Upgrade the test-runner (#184)
 * Added support for user-provided parameters to reset-application-fixture (#177)
 * Continuing refinement of examples (#191)
 * Support for `.suppress` (#23)
 * Support for group-options when creating rest-proxy client for the test-machine (#206)
 * PR Template (#187)
 * A new edn serde without the un-necessary newline (#190)

### Fixed

 * Fail fast throwing an exception as soon as a command fails (#186)
 * Throw an exception on unknown commands, useful to detect typos early (#182)
 * Fixed add-key (part of publishing pipeline) (#181)
 * Skip deploy_snapshots job for external contributors (#194)
 * Only numbers should be coercable (#203)
 * Small refactor to implementation of rest-proxy transport (#205)
 * topics-ready? does not dereference the returned deferred (#193)

## [0.6.8] - [2019-08-22]

### Fixed

 * Fix test machine status middleware (#157)
 * Fix application reset fixture to use bootstrap servers form app-config (#157)
 * Fix type-hint call to `KafkaAvroDeserializer.deseialize` to remove warning (#157)

## [0.6.7] - [2019-07-30]

### Added

 * Allow specification of :deserialization-properties (#157)
 * Back-fill a few tests of jackdaw.client.partitioning (#165)

### Changed

 * Upgrade Clojure version to 1.10.1 (#159)
 * Partitioner in test-machine write command updated to match streams (#139)
 * Reformatted all the code using cljfmt (#173)

### Fixed

 * Delete duplicated tests (#165)
 * Documentation/Examples fixes (#166, #168)
 * Do not assume result of executing command is a map (#164)
 * Supply `key-serde` as well as `value-serde` in `aggregate` methods (#172)

## [0.6.6] - [2019-06-20]

### Added

 * Auto-coercion of clojure numbers if possible (#135)
 * Added more explicit information about commit signing Contributing guide (#150)

### Fixed

 * Merger instance required for session window aggregation (#142)
 * Fixed mis-leading parameter names relating to global ktables (#147)
 * Select matching record from union during serialization (#149)
 * Fixed typo in one of the code examples in the streams guide (#151)

## [0.6.5] - [2019-06-14]

### Added

 * Add Add `:do!` and `:inspect` test commands (#141)

### Changed

 * Fix regression in multi-topic stream constructor (#143)
 * Stop swallowing errors in test-machine (#144)
 * Include kafka-streams-test-utils so users don't have to (#138)

## [0.6.4] - [2019-05-02]

### Added

 * Add changelog and contributing files (#122)
 * Add test-machine example to the word-count example application (#120)
 * Add new arities for aggregate and reduce (#132)
 * Add sign-off to contributing file (#123)

### Changed

 * Ensure user-supplied partitions are cast to `int` before handing
   them to the underlying kafka producer (#124)
 * Make the test for the rest-proxy transport use keywords to identify topics (#120)
 * Resolve dependency conflict reported by lein deps :tree (#125)
 * Fix a typo in the `service-ready?` test fixture (#121)
 * Make sure mock dirver is closed after use (#128)
 * Fix Jackdaw version for Word Count example (#131)
 * Update changelog for 0.6.4 release (#124)

### Removed

 * Delete a couple of overly verbose logging statements (#124)


## [0.6.3] - [2019-03-28]

### Added

None

### Changed

 * Upgrade Kafka dependency to 2.2.0 (#123)

### Removed

None


## [0.6.2] - [2019-03-21]

### Added

 * Improvement and clarification of documentation (on-going) (#116, #117, #118)
 * Support for including a literal avro schema in the topic definitions resolved by the default resolver (#109)
 * Support for including a custom :partition-fn in kafka streams operations that write records (#103)

### Changed

 * Implement kibit recommendations (#118)
 * Word-count example (#108)
   - Log to file instead of stdout
   - A few simplifications in the implementation
 * In the streams mock driver, get-records now returns a vector of "datafied" producer-records rather than simply the k,v pairs (part of #103)

### Removed

None
