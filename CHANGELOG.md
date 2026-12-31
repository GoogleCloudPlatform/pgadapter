# Changelog

## [0.57.4](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.57.3...v0.57.4) (2026-12-31)


### Bug Fixes

* **deps:** update Cloud Spanner Emulator to 1.5.63 ([#5367](https://github.com/GoogleCloudPlatform/pgadapter/issues/5367)) ([717ca06](https://github.com/GoogleCloudPlatform/pgadapter/commit/717ca068570598af991743bf7d2e4f5ac8390b0f))
* **deps:** update eclipse-temurin:25-jre-noble base image index digest ([#5334](https://github.com/GoogleCloudPlatform/pgadapter/issues/5334)) ([4f85a80](https://github.com/GoogleCloudPlatform/pgadapter/commit/4f85a80165cd88d71d8734da597b4ca2ce9d6229))

## [0.57.3](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.57.2...v0.57.3) (2026-12-17)


### Bug Fixes

* **deps:** update Maven builder, Cloud Spanner Emulator (1.5.62), and eclipse-temurin index ([#5324](https://github.com/GoogleCloudPlatform/pgadapter/issues/5324)) ([bd3de3c](https://github.com/GoogleCloudPlatform/pgadapter/commit/bd3de3caec50f9329047be94048ca1ac14764635))

## [0.57.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.57.1...v0.57.2) (2026-12-16)


### Bug Fixes

* **deps:** update eclipse-temurin:25-jre-noble base image digest ([#5320](https://github.com/GoogleCloudPlatform/pgadapter/issues/5320)) ([ac4e5fb](https://github.com/GoogleCloudPlatform/pgadapter/commit/ac4e5fbf2439790380124aa7779d17e36a82a6ce))
* harden JDBC metadata statement rewriting against injection ([#5262](https://github.com/GoogleCloudPlatform/pgadapter/issues/5262)) ([4fa7558](https://github.com/GoogleCloudPlatform/pgadapter/commit/4fa75581d8efa3b03245bf0182cf08a1b4698a6a))
* respect SQL literals and call boundaries in catalog rewrites ([#5261](https://github.com/GoogleCloudPlatform/pgadapter/issues/5261)) ([350d13b](https://github.com/GoogleCloudPlatform/pgadapter/commit/350d13b53a6d0161817974c9037ae1532c350589))


### Dependencies

* update dependency org.liquibase:liquibase-maven-plugin to v5.0.5 ([#5305](https://github.com/GoogleCloudPlatform/pgadapter/issues/5305)) ([ca31439](https://github.com/GoogleCloudPlatform/pgadapter/commit/ca314391b7e2aab4478bcccd2d361c314b77ced4))

## [0.57.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.57.0...v0.57.1) (2026-12-11)


### Bug Fixes

* avoid unbounded ArrayList pre-allocation in ArrayLiteralParser ([#5278](https://github.com/GoogleCloudPlatform/pgadapter/issues/5278)) ([d4ff607](https://github.com/GoogleCloudPlatform/pgadapter/commit/d4ff607a5ad8b9b8f7df1efe3aa6b81e0dafe084))
* bind Go wrapper Docker port to loopback (127.0.0.1) ([#5275](https://github.com/GoogleCloudPlatform/pgadapter/issues/5275)) ([6911e58](https://github.com/GoogleCloudPlatform/pgadapter/commit/6911e58dc8ec34244d93f792d9bdbbf7fa59bd94))
* **deps:** update cloud-spanner-emulator base image to 1.5.60 ([#5294](https://github.com/GoogleCloudPlatform/pgadapter/issues/5294)) ([acd0f93](https://github.com/GoogleCloudPlatform/pgadapter/commit/acd0f933a514e3fd61fffe335dd0b1e608062eac))
* **deps:** update eclipse-temurin:25-jre-noble base image digest ([#5280](https://github.com/GoogleCloudPlatform/pgadapter/issues/5280)) ([9986760](https://github.com/GoogleCloudPlatform/pgadapter/commit/99867600ed55516615619ffe1c0d19d7e4a0cbbf))
* **deps:** update gcr.io/distroless/java25-debian13:nonroot base image digest ([#5283](https://github.com/GoogleCloudPlatform/pgadapter/issues/5283)) ([f89832c](https://github.com/GoogleCloudPlatform/pgadapter/commit/f89832ca125998df42345863c330f65826dfd1c4))
* **deps:** update maven base image digest in Dockerfiles ([#5273](https://github.com/GoogleCloudPlatform/pgadapter/issues/5273)) ([25b49cb](https://github.com/GoogleCloudPlatform/pgadapter/commit/25b49cb95463f2c6ee0c603b76106d12984d5e43))


### Dependencies

* pin Spanner emulator image to 1.5.59 with digest ([#5279](https://github.com/GoogleCloudPlatform/pgadapter/issues/5279)) ([ae5fb80](https://github.com/GoogleCloudPlatform/pgadapter/commit/ae5fb8065e2f900a23145359991e6b271eb0dd7c))
* update dependency org.postgresql:postgresql to v42.7.15 ([#5255](https://github.com/GoogleCloudPlatform/pgadapter/issues/5255)) ([9b4f14e](https://github.com/GoogleCloudPlatform/pgadapter/commit/9b4f14e7bafe7545cc1ee579cb01f02c8cbe66ca))

## [0.57.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.56.4...v0.57.0) (2026-12-02)


### Features

* use the default isolation level of the database ([#5205](https://github.com/GoogleCloudPlatform/pgadapter/issues/5205)) ([455d453](https://github.com/GoogleCloudPlatform/pgadapter/commit/455d453d50ac60409a44158e63329d87ecaa7ee2))


### Bug Fixes

* bound wire message length and allocate buffers incrementally ([#5234](https://github.com/GoogleCloudPlatform/pgadapter/issues/5234)) ([4207165](https://github.com/GoogleCloudPlatform/pgadapter/commit/4207165b32c542d2896df2d2b4ee9a97336b7afc))
* bound wire message parameters and reject pre-auth control messages ([#5239](https://github.com/GoogleCloudPlatform/pgadapter/issues/5239)) ([cd1a1e5](https://github.com/GoogleCloudPlatform/pgadapter/commit/cd1a1e598c334252a798d26eb5629246aa0b7643))
* **deps:** pin distroless java25-debian13 base image digest ([#5231](https://github.com/GoogleCloudPlatform/pgadapter/issues/5231)) ([4d2fd89](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d2fd894f947ce11d55bfea4def3c2eafcb00b09))
* **deps:** update base container image digests in Dockerfiles ([#5270](https://github.com/GoogleCloudPlatform/pgadapter/issues/5270)) ([cf5fbaa](https://github.com/GoogleCloudPlatform/pgadapter/commit/cf5fbaa36c11f023597d74cd6a06ae749ed02957))
* **deps:** update base OS container image digests ([#5217](https://github.com/GoogleCloudPlatform/pgadapter/issues/5217)) ([17f3749](https://github.com/GoogleCloudPlatform/pgadapter/commit/17f374946a353bf7c88beb2315dedc8a3a8d0a8d))
* **deps:** update maven base image digest in Dockerfiles ([#5265](https://github.com/GoogleCloudPlatform/pgadapter/issues/5265)) ([92ea9f7](https://github.com/GoogleCloudPlatform/pgadapter/commit/92ea9f70ede6ddb365c1b891b93084ac327903c1))
* **deps:** update maven builder base image digest ([#5218](https://github.com/GoogleCloudPlatform/pgadapter/issues/5218)) ([e3ec938](https://github.com/GoogleCloudPlatform/pgadapter/commit/e3ec938744c5b9dd9fdcc5cb48a5e952d05502a5))
* harden and optimize binary array parsing ([#5267](https://github.com/GoogleCloudPlatform/pgadapter/issues/5267)) ([f32534e](https://github.com/GoogleCloudPlatform/pgadapter/commit/f32534eadcc6b5342dce43610765aef96d24f2a5))
* prevent DoS when parsing integer parameters in scientific notation ([#5219](https://github.com/GoogleCloudPlatform/pgadapter/issues/5219)) ([3c3505c](https://github.com/GoogleCloudPlatform/pgadapter/commit/3c3505ca9a1e2835791ad7b5abfb6eec22346326))
* prevent infinite loop and NPE on malformed CREATE TABLE statements ([#5226](https://github.com/GoogleCloudPlatform/pgadapter/issues/5226)) ([85ed520](https://github.com/GoogleCloudPlatform/pgadapter/commit/85ed52042c61818406a74a27c309d7f06a457200))
* prevent infinite loop on truncated binary COPY header extension ([#5227](https://github.com/GoogleCloudPlatform/pgadapter/issues/5227)) ([c31f4c9](https://github.com/GoogleCloudPlatform/pgadapter/commit/c31f4c9d59d332df3656c11addbaab7c2b1481af))
* prevent polynomial ReDoS in psql meta-command regexes ([#5268](https://github.com/GoogleCloudPlatform/pgadapter/issues/5268)) ([9e10d7f](https://github.com/GoogleCloudPlatform/pgadapter/commit/9e10d7f305d1f1cea2e8c5d084c49f4a92f5f95c))
* prevent quadratic ReDoS when normalizing LIKE operators ([#5266](https://github.com/GoogleCloudPlatform/pgadapter/issues/5266)) ([4e02f0a](https://github.com/GoogleCloudPlatform/pgadapter/commit/4e02f0a7171b88dd7238bf82b0bf47954e2d3877))
* prevent unbounded memory allocation in binary COPY parser ([#5232](https://github.com/GoogleCloudPlatform/pgadapter/issues/5232)) ([80c94d8](https://github.com/GoogleCloudPlatform/pgadapter/commit/80c94d8b4091eb334dd3139ed7e27b8843db0e4e))
* redact credentials and cancel secrets from PGAdapter logs ([#5220](https://github.com/GoogleCloudPlatform/pgadapter/issues/5220)) ([e0bbc27](https://github.com/GoogleCloudPlatform/pgadapter/commit/e0bbc27c61d7f10c3f456fa6c248899af7b1517e))
* unflake Drizzle sample stale read and retry aborted transactions ([#5223](https://github.com/GoogleCloudPlatform/pgadapter/issues/5223)) ([6be7807](https://github.com/GoogleCloudPlatform/pgadapter/commit/6be7807bc398b484fd25908ac5ce81d8648b80d5))
* use 25-jre-noble base image and remove gateway_main from emulator ([#5264](https://github.com/GoogleCloudPlatform/pgadapter/issues/5264)) ([297c4c7](https://github.com/GoogleCloudPlatform/pgadapter/commit/297c4c720e20a0a7f841e40c2970521b15818c1b))


### Dependencies

* update dependency com.google.googlejavaformat:google-java-format to v2 ([#5122](https://github.com/GoogleCloudPlatform/pgadapter/issues/5122)) ([470c511](https://github.com/GoogleCloudPlatform/pgadapter/commit/470c51108bc7d7c48cc96127182f24579f2daa2c))
* update dependency com.google.re2j:re2j to v1.9 ([#5248](https://github.com/GoogleCloudPlatform/pgadapter/issues/5248)) ([ababcd0](https://github.com/GoogleCloudPlatform/pgadapter/commit/ababcd050bf8174ab292e9d586b9ab5874451679))
* update dependency google.auth to v2.63.1 ([#5249](https://github.com/GoogleCloudPlatform/pgadapter/issues/5249)) ([3d8c293](https://github.com/GoogleCloudPlatform/pgadapter/commit/3d8c29325d4e12e5ac03be7569174f10cb304e2b))
* update dependency gunicorn to v27 ([#5170](https://github.com/GoogleCloudPlatform/pgadapter/issues/5170)) ([da031a0](https://github.com/GoogleCloudPlatform/pgadapter/commit/da031a0faaf42186daf5d480c159b27ec0cca0af))
* update dependency json to '&lt; 3.2.1' ([#5250](https://github.com/GoogleCloudPlatform/pgadapter/issues/5250)) ([035fa86](https://github.com/GoogleCloudPlatform/pgadapter/commit/035fa86b907f28d9908d05400b22131cdf3d462a))
* update dependency npgsql to 10.0.4 ([#5241](https://github.com/GoogleCloudPlatform/pgadapter/issues/5241)) ([f107140](https://github.com/GoogleCloudPlatform/pgadapter/commit/f107140f8bc6917ccbaed2b4d150d59ab00dc891))
* update dependency org.hibernate.orm:hibernate-core to v7.4.17.final ([#5214](https://github.com/GoogleCloudPlatform/pgadapter/issues/5214)) ([e5dfc5c](https://github.com/GoogleCloudPlatform/pgadapter/commit/e5dfc5cd3995274c15da1cbd8f2996327d4e8903))
* update dependency org.postgresql:postgresql to v42.7.15 ([#5242](https://github.com/GoogleCloudPlatform/pgadapter/issues/5242)) ([ca418d8](https://github.com/GoogleCloudPlatform/pgadapter/commit/ca418d81d215cc31a485ebdfcae7f4ae38cc37ab))
* update dependency org.springframework.boot:spring-boot-dependencies to v4.2.0 ([#5216](https://github.com/GoogleCloudPlatform/pgadapter/issues/5216)) ([a0c4571](https://github.com/GoogleCloudPlatform/pgadapter/commit/a0c4571d1414562f1fc7d0cfbc78bd1d707d4aef))
* update dependency org.springframework.boot:spring-boot-starter-parent to v4.2.0 ([#5081](https://github.com/GoogleCloudPlatform/pgadapter/issues/5081)) ([363a5c3](https://github.com/GoogleCloudPlatform/pgadapter/commit/363a5c3cc4f11d5b28bbe02d5bdf2d026b316692))
* update dependency python ([#5102](https://github.com/GoogleCloudPlatform/pgadapter/issues/5102)) ([33e9ff3](https://github.com/GoogleCloudPlatform/pgadapter/commit/33e9ff32f1c683ca223441f9f327f2be0b32ba64))
* update dependency ruby to v4.0.10 ([#5215](https://github.com/GoogleCloudPlatform/pgadapter/issues/5215)) ([93bfe73](https://github.com/GoogleCloudPlatform/pgadapter/commit/93bfe73a8635f37d36b193862473d2f0b364fafe))
* update dependency testcontainers to 4.17.0 ([#5193](https://github.com/GoogleCloudPlatform/pgadapter/issues/5193)) ([39c37f5](https://github.com/GoogleCloudPlatform/pgadapter/commit/39c37f519a39da261ba7ef1d4557a74d550f0475))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v594 ([#5203](https://github.com/GoogleCloudPlatform/pgadapter/issues/5203)) ([b8ffcea](https://github.com/GoogleCloudPlatform/pgadapter/commit/b8ffcea1e4f69169c1f46db6278fc4ac25ba2edf))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v594.0.1 ([#5243](https://github.com/GoogleCloudPlatform/pgadapter/issues/5243)) ([9847aeb](https://github.com/GoogleCloudPlatform/pgadapter/commit/9847aeb866a48802cee6d0c27d9d3bd9caa55ac5))
* update maven docker tag to v3.10.2 ([#5245](https://github.com/GoogleCloudPlatform/pgadapter/issues/5245)) ([6dad247](https://github.com/GoogleCloudPlatform/pgadapter/commit/6dad2477082c6dbf49bdb8c100c585c4d27634d2))
* update module cloud.google.com/go/spanner to v1.96.2 ([#5246](https://github.com/GoogleCloudPlatform/pgadapter/issues/5246)) ([6a61c3a](https://github.com/GoogleCloudPlatform/pgadapter/commit/6a61c3a9dc2d2690fa610ea9f57525103fa04d4e))
* update module github.com/googlecloudplatform/pgadapter/wrappers/golang to v0.56.4 ([#5209](https://github.com/GoogleCloudPlatform/pgadapter/issues/5209)) ([679a312](https://github.com/GoogleCloudPlatform/pgadapter/commit/679a312f607577f50725a350ce241a77d33e0f0a))
* update module github.com/montanaflynn/stats to v0.15.0 ([#5254](https://github.com/GoogleCloudPlatform/pgadapter/issues/5254)) ([9a33e8b](https://github.com/GoogleCloudPlatform/pgadapter/commit/9a33e8b6e74b4fea027d8d65116806e3cb9a76e5))
* update module google.golang.org/api to v0.317.0 ([#5251](https://github.com/GoogleCloudPlatform/pgadapter/issues/5251)) ([ca484f2](https://github.com/GoogleCloudPlatform/pgadapter/commit/ca484f24b7d31eb64c83503d894fce9bda7b4509))
* update ruby/setup-ruby action to v1.341.0 ([#5200](https://github.com/GoogleCloudPlatform/pgadapter/issues/5200)) ([593cc79](https://github.com/GoogleCloudPlatform/pgadapter/commit/593cc79de618c1a0834d3cc07b3770add1162e29))
* update ruby/setup-ruby action to v1.346.0 ([#5257](https://github.com/GoogleCloudPlatform/pgadapter/issues/5257)) ([c79145d](https://github.com/GoogleCloudPlatform/pgadapter/commit/c79145d59f8567b54e87aa0267ec279d0106ad3c))
* update spring-boot.version to v4.2.0 ([#5252](https://github.com/GoogleCloudPlatform/pgadapter/issues/5252)) ([96ef1e6](https://github.com/GoogleCloudPlatform/pgadapter/commit/96ef1e6cddc4f8acc80f2353fc589603f66a510d))

## [0.56.4](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.56.3...v0.56.4) (2026-11-18)


### Bug Fixes

* **deps:** update base container image digests in Dockerfiles ([#5202](https://github.com/GoogleCloudPlatform/pgadapter/issues/5202)) ([7948ab3](https://github.com/GoogleCloudPlatform/pgadapter/commit/7948ab3f13519081c8d8a2f87984902a289a62d4))
* **deps:** update libraries-bom to 26.94.0 and google-cloud-spanner-bom to 6.128.0 ([#5196](https://github.com/GoogleCloudPlatform/pgadapter/issues/5196)) ([fe46c9c](https://github.com/GoogleCloudPlatform/pgadapter/commit/fe46c9ca4afda8aa925dbd040d0eab679f83a9a7))


### Dependencies

* update actions/setup-go action to v7.1.0 ([#5195](https://github.com/GoogleCloudPlatform/pgadapter/issues/5195)) ([3b3d0c5](https://github.com/GoogleCloudPlatform/pgadapter/commit/3b3d0c5285e1982e3bcfe85babadc8950026e98f))
* update actions/setup-java action to v6.3.0 ([#5189](https://github.com/GoogleCloudPlatform/pgadapter/issues/5189)) ([85437d1](https://github.com/GoogleCloudPlatform/pgadapter/commit/85437d1ad9346737d885da7b6bbbb8a490a8a999))
* update dependency coverlet.collector to 10.1.1 ([#5192](https://github.com/GoogleCloudPlatform/pgadapter/issues/5192)) ([cfe36d6](https://github.com/GoogleCloudPlatform/pgadapter/commit/cfe36d6a24f23cefee7ca2464596ac4e4bd15c3e))
* update dependency org.hibernate.orm:hibernate-core to v7.4.16.final ([#5190](https://github.com/GoogleCloudPlatform/pgadapter/issues/5190)) ([f13a6eb](https://github.com/GoogleCloudPlatform/pgadapter/commit/f13a6eb70fb74d9047712fd6fab17cd7fe2b2e69))
* update dependency sqlalchemy to v2.1.9 ([#5194](https://github.com/GoogleCloudPlatform/pgadapter/issues/5194)) ([b293e0e](https://github.com/GoogleCloudPlatform/pgadapter/commit/b293e0e9e423ad5563cd215e7cb53343d4deac6c))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v593 ([#5174](https://github.com/GoogleCloudPlatform/pgadapter/issues/5174)) ([07d38e0](https://github.com/GoogleCloudPlatform/pgadapter/commit/07d38e06d4638c9877a5871c8537b0a3ccb3d798))
* update module github.com/googlecloudplatform/pgadapter/wrappers/golang to v0.56.3 ([#5176](https://github.com/GoogleCloudPlatform/pgadapter/issues/5176)) ([8c23f21](https://github.com/GoogleCloudPlatform/pgadapter/commit/8c23f2172a7c2bc743bba488841c2876d77040ca))
* update module github.com/moby/moby/api to v1.57.0 ([#5179](https://github.com/GoogleCloudPlatform/pgadapter/issues/5179)) ([7b6a545](https://github.com/GoogleCloudPlatform/pgadapter/commit/7b6a5450f6d4cd18546253a5202def8f4ecfafd8))
* update module go.opentelemetry.io/otel/sdk to v1.47.0 [security] ([#5186](https://github.com/GoogleCloudPlatform/pgadapter/issues/5186)) ([4d7be04](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d7be04d71562cff853a3e6896c063b3df73413f))
* update module go.opentelemetry.io/otel/trace to v1.47.0 [security] ([#5187](https://github.com/GoogleCloudPlatform/pgadapter/issues/5187)) ([cc1a529](https://github.com/GoogleCloudPlatform/pgadapter/commit/cc1a529bbd1cff739dc47b9a2a0807ba122ad7eb))
* update module google.golang.org/api to v0.314.0 ([#5177](https://github.com/GoogleCloudPlatform/pgadapter/issues/5177)) ([b966282](https://github.com/GoogleCloudPlatform/pgadapter/commit/b966282bb8eeec62a8dd0ba7b653a749e265c472))
* update module google.golang.org/api to v0.315.0 ([#5188](https://github.com/GoogleCloudPlatform/pgadapter/issues/5188)) ([2c43da3](https://github.com/GoogleCloudPlatform/pgadapter/commit/2c43da395f86b8268e44cb3cfd4794399533a468))
* update module google.golang.org/api to v0.316.0 ([#5199](https://github.com/GoogleCloudPlatform/pgadapter/issues/5199)) ([a917f46](https://github.com/GoogleCloudPlatform/pgadapter/commit/a917f4627abdbedce881e9d3087bb7e656c7d4e8))

## [0.56.3](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.56.2...v0.56.3) (2026-11-12)


### Bug Fixes

* allow rollback to savepoint after statement error in transaction ([#5099](https://github.com/GoogleCloudPlatform/pgadapter/issues/5099)) ([fbc1ee6](https://github.com/GoogleCloudPlatform/pgadapter/commit/fbc1ee628b2de605270f661924aab1c881d7bbff))
* **deps:** update base container image digests in Dockerfiles ([#5145](https://github.com/GoogleCloudPlatform/pgadapter/issues/5145)) ([f693fb2](https://github.com/GoogleCloudPlatform/pgadapter/commit/f693fb27d0b6154345742887110de3a901544dc5))
* Fix re-execution of prepared COPY TO STDOUT statements ([#5090](https://github.com/GoogleCloudPlatform/pgadapter/issues/5090)) ([4cbf688](https://github.com/GoogleCloudPlatform/pgadapter/commit/4cbf688296d04d6e98b35311ae333e3c0552b5a5))
* prevent connection hang when client disconnects during COPY FROM STDIN ([#5100](https://github.com/GoogleCloudPlatform/pgadapter/issues/5100)) ([baa95a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/baa95a8f84d5db3ac82a662067997ec4120bcb8c))
* restrict startup connection options and validate database names ([#5134](https://github.com/GoogleCloudPlatform/pgadapter/issues/5134)) ([d04b2c0](https://github.com/GoogleCloudPlatform/pgadapter/commit/d04b2c0123d27f6053453845f25b214d873f3f30))
* validate and harden pre-authentication wire messages ([#5140](https://github.com/GoogleCloudPlatform/pgadapter/issues/5140)) ([5d9d3d2](https://github.com/GoogleCloudPlatform/pgadapter/commit/5d9d3d2e01ee2ce0221b757a2d6c5a76ff2ed52d))


### Dependencies

* remove dependency org.bouncycastle:bcpkix-jdk18on ([#5149](https://github.com/GoogleCloudPlatform/pgadapter/issues/5149)) ([db344c6](https://github.com/GoogleCloudPlatform/pgadapter/commit/db344c622b24768817e2411f9132b54ef858d8e5))
* setup dependabot for samples ([#5153](https://github.com/GoogleCloudPlatform/pgadapter/issues/5153)) ([13c58bd](https://github.com/GoogleCloudPlatform/pgadapter/commit/13c58bd833d6fd14f594e0d4ab69f619630b996c))
* update actions/setup-java action to v6.2.0 ([#5094](https://github.com/GoogleCloudPlatform/pgadapter/issues/5094)) ([bc78c74](https://github.com/GoogleCloudPlatform/pgadapter/commit/bc78c7427b35305e55175e6323c52e064a40bdf3))
* update dependency @google-cloud/spanner to v9 ([#4945](https://github.com/GoogleCloudPlatform/pgadapter/issues/4945)) ([f9a2760](https://github.com/GoogleCloudPlatform/pgadapter/commit/f9a2760d4619a6d66af3fb4c8a459972e8ecf4ec))
* update dependency com.fasterxml.jackson.core:jackson-databind to v2.23.0 ([#5121](https://github.com/GoogleCloudPlatform/pgadapter/issues/5121)) ([0022c49](https://github.com/GoogleCloudPlatform/pgadapter/commit/0022c4956bf40c8ff4d3f8b15b298f08f37312b2))
* update dependency com.google.googlejavaformat:google-java-format to v1.37.0 ([#5006](https://github.com/GoogleCloudPlatform/pgadapter/issues/5006)) ([9315d39](https://github.com/GoogleCloudPlatform/pgadapter/commit/9315d39d0335ad81cbd313a653f1fed1041cde4d))
* update dependency django to v5.2.19 ([#5076](https://github.com/GoogleCloudPlatform/pgadapter/issues/5076)) ([e2d8996](https://github.com/GoogleCloudPlatform/pgadapter/commit/e2d8996dfe800746dd7a6b8e57c28bc001e0d7f7))
* update dependency django to v6 ([#4492](https://github.com/GoogleCloudPlatform/pgadapter/issues/4492)) ([9d647ee](https://github.com/GoogleCloudPlatform/pgadapter/commit/9d647ee09d8658a9c7c1d61e5d07b89246f8fcdd))
* update dependency dotenv to v18 ([#4946](https://github.com/GoogleCloudPlatform/pgadapter/issues/4946)) ([5d62a79](https://github.com/GoogleCloudPlatform/pgadapter/commit/5d62a796e07aa517e196bc7d53c6ed7940e6cd89))
* update dependency dotnet-sdk to v11 ([#5166](https://github.com/GoogleCloudPlatform/pgadapter/issues/5166)) ([3ee60d8](https://github.com/GoogleCloudPlatform/pgadapter/commit/3ee60d8018a006f8d61cf83929685209cc115830))
* update dependency express to v5 ([#5124](https://github.com/GoogleCloudPlatform/pgadapter/issues/5124)) ([95835a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/95835a823e6ecef3880dd123ac230c5a9890edd2))
* update dependency google.auth to v2.62.1 ([#5096](https://github.com/GoogleCloudPlatform/pgadapter/issues/5096)) ([4a4a80e](https://github.com/GoogleCloudPlatform/pgadapter/commit/4a4a80e802650e10b0653add24213b8bab6f7d59))
* update dependency google.auth to v2.62.2 ([#5142](https://github.com/GoogleCloudPlatform/pgadapter/issues/5142)) ([7bb479a](https://github.com/GoogleCloudPlatform/pgadapter/commit/7bb479a0069bc8cd99e337bbfa25ed9a9c72dac7))
* update dependency io.opentelemetry:opentelemetry-bom to v1.68.0 ([#5097](https://github.com/GoogleCloudPlatform/pgadapter/issues/5097)) ([bf7730d](https://github.com/GoogleCloudPlatform/pgadapter/commit/bf7730d0373c822dc01dda477fc7a9066321e0cb))
* update dependency json to '&lt; 3.1.1' ([#4860](https://github.com/GoogleCloudPlatform/pgadapter/issues/4860)) ([6852615](https://github.com/GoogleCloudPlatform/pgadapter/commit/68526159018eb39fdf830c27d7415df334f2730e))
* update dependency microsoft.net.test.sdk to 18.11.0 ([#5098](https://github.com/GoogleCloudPlatform/pgadapter/issues/5098)) ([e1cef11](https://github.com/GoogleCloudPlatform/pgadapter/commit/e1cef11cac3ab3743f652e6d09382a06ba6611b2))
* update dependency microsoft.net.test.sdk to 18.12.0 ([#5148](https://github.com/GoogleCloudPlatform/pgadapter/issues/5148)) ([6a8df6d](https://github.com/GoogleCloudPlatform/pgadapter/commit/6a8df6da4310e5a714066b8ace47ec4923764678))
* update dependency node to v26 ([#5125](https://github.com/GoogleCloudPlatform/pgadapter/issues/5125)) ([bb87eb3](https://github.com/GoogleCloudPlatform/pgadapter/commit/bb87eb3d30bdf108187f41dba2f6fe8815c63c08))
* update dependency nunit3testadapter to 6.3.1 ([#5077](https://github.com/GoogleCloudPlatform/pgadapter/issues/5077)) ([c0a5a40](https://github.com/GoogleCloudPlatform/pgadapter/commit/c0a5a40242c50a4da439794e5badec0362151a3e))
* update dependency org.hibernate.orm:hibernate-core to v7.4.15.final ([#5108](https://github.com/GoogleCloudPlatform/pgadapter/issues/5108)) ([6e140ea](https://github.com/GoogleCloudPlatform/pgadapter/commit/6e140eabcee5df65b948c2bb5c08277b11fa2767))
* update dependency org.liquibase:liquibase-maven-plugin to v5.0.4 ([#4771](https://github.com/GoogleCloudPlatform/pgadapter/issues/4771)) ([21e319c](https://github.com/GoogleCloudPlatform/pgadapter/commit/21e319ce09e72da739ceeb86625c12e158891bfe))
* update dependency org.postgresql:postgresql to v42.7.14 ([#5078](https://github.com/GoogleCloudPlatform/pgadapter/issues/5078)) ([1da8c8e](https://github.com/GoogleCloudPlatform/pgadapter/commit/1da8c8e5a2e41d40e343ac436e4f37fc67c0948e))
* update dependency org.springframework.boot:spring-boot-dependencies to v4.1.2 ([#5079](https://github.com/GoogleCloudPlatform/pgadapter/issues/5079)) ([57d128e](https://github.com/GoogleCloudPlatform/pgadapter/commit/57d128ed4b70472e8c976cda1cbddaea50f53148))
* update dependency prisma to v7.10.1 ([#5082](https://github.com/GoogleCloudPlatform/pgadapter/issues/5082)) ([161c199](https://github.com/GoogleCloudPlatform/pgadapter/commit/161c199d82c5380ef760704d96a04adaf49a7c64))
* update dependency psycopg to v3.3.9 ([#5146](https://github.com/GoogleCloudPlatform/pgadapter/issues/5146)) ([7bad823](https://github.com/GoogleCloudPlatform/pgadapter/commit/7bad823cc74a885c2de77a935af67218daa23fc5))
* update dependency pytz to v2026.6 ([#5103](https://github.com/GoogleCloudPlatform/pgadapter/issues/5103)) ([2d70d9f](https://github.com/GoogleCloudPlatform/pgadapter/commit/2d70d9f35b2190b80abd3174f08b84016420067c))
* update dependency ruby to v4.0.9 ([#5083](https://github.com/GoogleCloudPlatform/pgadapter/issues/5083)) ([dc040aa](https://github.com/GoogleCloudPlatform/pgadapter/commit/dc040aa1e92a65d5c9368cb8d4b388fcc76d4192))
* update dependency testcontainers to 4.16.0 ([#5104](https://github.com/GoogleCloudPlatform/pgadapter/issues/5104)) ([34497ae](https://github.com/GoogleCloudPlatform/pgadapter/commit/34497aefc172dabb165c1f52ea7d781e1e54d10e))
* update go toolchain directive to v1.27.3 ([#5084](https://github.com/GoogleCloudPlatform/pgadapter/issues/5084)) ([bc63c17](https://github.com/GoogleCloudPlatform/pgadapter/commit/bc63c178ef6da4eab4d08b667194a509bf172bd5))
* update go toolchain directive to v1.27.4 ([#5143](https://github.com/GoogleCloudPlatform/pgadapter/issues/5143)) ([08a2079](https://github.com/GoogleCloudPlatform/pgadapter/commit/08a20798b5dafd400569c640bce8a09d27f6a2f1))
* update golang docker tag to v1.27.3 ([#5085](https://github.com/GoogleCloudPlatform/pgadapter/issues/5085)) ([578fa83](https://github.com/GoogleCloudPlatform/pgadapter/commit/578fa832abab4ac228d5158a5c9b4599d3624dbc))
* update golang docker tag to v1.27.4 ([#5144](https://github.com/GoogleCloudPlatform/pgadapter/issues/5144)) ([be6deb2](https://github.com/GoogleCloudPlatform/pgadapter/commit/be6deb2ae98a9b2bdfbaf47720ac1f6c7e33b84c))
* update maven docker tag to v3.10.0 ([#5111](https://github.com/GoogleCloudPlatform/pgadapter/issues/5111)) ([f10883a](https://github.com/GoogleCloudPlatform/pgadapter/commit/f10883a6781b1e679b3e81d510a6f26ef9d8425c))
* update module cloud.google.com/go/spanner to v1.96.1 ([#5113](https://github.com/GoogleCloudPlatform/pgadapter/issues/5113)) ([253fe9d](https://github.com/GoogleCloudPlatform/pgadapter/commit/253fe9dc55b185c740455c42f6dea3f4990cda5d))
* update module github.com/googlecloudplatform/pgadapter/wrappers/golang to v0.56.2 ([#5087](https://github.com/GoogleCloudPlatform/pgadapter/issues/5087)) ([fdf65cc](https://github.com/GoogleCloudPlatform/pgadapter/commit/fdf65cc11821ca4dc221807027ed9179866f955b))
* update module github.com/jackc/pgx/v5 to v5.12.0 ([#5114](https://github.com/GoogleCloudPlatform/pgadapter/issues/5114)) ([7cf047a](https://github.com/GoogleCloudPlatform/pgadapter/commit/7cf047ab6137ff32bc257821ceae98436ee998f8))
* update module github.com/jackc/pgx/v5 to v5.13.0 ([#5154](https://github.com/GoogleCloudPlatform/pgadapter/issues/5154)) ([c97d8a5](https://github.com/GoogleCloudPlatform/pgadapter/commit/c97d8a51dc28c63a3e67ecee83a43d3803ef5c99))
* update module github.com/montanaflynn/stats to v0.14.0 ([#5116](https://github.com/GoogleCloudPlatform/pgadapter/issues/5116)) ([4d42236](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d42236b9fad4bd129685f287ee8692b690c0906))
* update module github.com/testcontainers/testcontainers-go to v0.45.0 ([#5117](https://github.com/GoogleCloudPlatform/pgadapter/issues/5117)) ([d0d7005](https://github.com/GoogleCloudPlatform/pgadapter/commit/d0d70054db2eb75aa3b91ce937d58d7440714c3e))
* update module golang.org/x/oauth2 to v0.38.0 ([#5155](https://github.com/GoogleCloudPlatform/pgadapter/issues/5155)) ([de83d36](https://github.com/GoogleCloudPlatform/pgadapter/commit/de83d36632eab28ca083927252a2acb2d83bc303))
* update module google.golang.org/api to v0.311.0 ([#5119](https://github.com/GoogleCloudPlatform/pgadapter/issues/5119)) ([7821d97](https://github.com/GoogleCloudPlatform/pgadapter/commit/7821d97f85c893756bb6fe3e77e230968f50df7f))
* update module google.golang.org/api to v0.313.0 ([#5165](https://github.com/GoogleCloudPlatform/pgadapter/issues/5165)) ([6b4f6e9](https://github.com/GoogleCloudPlatform/pgadapter/commit/6b4f6e9b9b4da003752c46a6fcf103fe8208945f))
* update ruby/setup-ruby action to v1.338.0 ([#5120](https://github.com/GoogleCloudPlatform/pgadapter/issues/5120)) ([e7236e3](https://github.com/GoogleCloudPlatform/pgadapter/commit/e7236e38a508c3c85ce0d7f3cc74434b90d03c3e))
* update spring-boot.version to v4.1.2 ([#5089](https://github.com/GoogleCloudPlatform/pgadapter/issues/5089)) ([a8ec7f6](https://github.com/GoogleCloudPlatform/pgadapter/commit/a8ec7f6b36a0aca67e48b6ee5106bcf3626ad506))

## [0.56.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.56.1...v0.56.2) (2026-11-04)


### Bug Fixes

* avoid implicit transaction when query is pipelined with client-side statements ([#4976](https://github.com/GoogleCloudPlatform/pgadapter/issues/4976)) ([6611262](https://github.com/GoogleCloudPlatform/pgadapter/commit/66112624161618d5bf7fe77ba18b1cffce173cfe))
* improve PostgreSQL interval text parsing and test coverage ([#4967](https://github.com/GoogleCloudPlatform/pgadapter/issues/4967)) ([65ecc1f](https://github.com/GoogleCloudPlatform/pgadapter/commit/65ecc1faa6c0957a7f0eaf7c54bfe3c253cf0c8c))
* safely handle schema expansion on prepared statements with results ([#4929](https://github.com/GoogleCloudPlatform/pgadapter/issues/4929)) ([7cf8bee](https://github.com/GoogleCloudPlatform/pgadapter/commit/7cf8beea92807a15907875ec55c7c281c6fc11b5))
* support binary timestamps before year 0031 ([#4972](https://github.com/GoogleCloudPlatform/pgadapter/issues/4972)) ([02b9f5b](https://github.com/GoogleCloudPlatform/pgadapter/commit/02b9f5b9217fb9484595ac3f6e00f0e51b540992))
* support queries starting with parentheses ([#4973](https://github.com/GoogleCloudPlatform/pgadapter/issues/4973)) ([e1db4d8](https://github.com/GoogleCloudPlatform/pgadapter/commit/e1db4d86a1b1a6b46c9cbdf8f16c51f5afcd9d81))


### Dependencies

* update base container image digests in Dockerfiles ([#5067](https://github.com/GoogleCloudPlatform/pgadapter/issues/5067)) ([5dff4b1](https://github.com/GoogleCloudPlatform/pgadapter/commit/5dff4b1726e67ea589f69dc101a34996652b9c64))
* update dependency @prisma/adapter-pg to v7.10.1 ([#5071](https://github.com/GoogleCloudPlatform/pgadapter/issues/5071)) ([08a36d5](https://github.com/GoogleCloudPlatform/pgadapter/commit/08a36d5b620170ff2e248d90da8fdaad20e7c752))
* update dependency @prisma/client to v7.10.1 ([#5073](https://github.com/GoogleCloudPlatform/pgadapter/issues/5073)) ([a4056c5](https://github.com/GoogleCloudPlatform/pgadapter/commit/a4056c596b06ae28412fe9109c0f0a4cf37dca90))
* update dependency org.hibernate.orm:hibernate-core to v7.4.12.final ([#4991](https://github.com/GoogleCloudPlatform/pgadapter/issues/4991)) ([a8b2576](https://github.com/GoogleCloudPlatform/pgadapter/commit/a8b2576b59f583c9be4b04144ac5fedf09daa122))
* update dependency psycopg to v3.3.8 ([#5070](https://github.com/GoogleCloudPlatform/pgadapter/issues/5070)) ([0fa7f05](https://github.com/GoogleCloudPlatform/pgadapter/commit/0fa7f051652629c8d8caf64aa3e5262b08281585))
* update dependency sqlalchemy to v2.1.8 ([#4975](https://github.com/GoogleCloudPlatform/pgadapter/issues/4975)) ([2592f76](https://github.com/GoogleCloudPlatform/pgadapter/commit/2592f76ea48866f1ce74226663293029ead687e4))
* update module github.com/go-jose/go-jose/v4 to v4.1.6 [security] ([#5051](https://github.com/GoogleCloudPlatform/pgadapter/issues/5051)) ([d7de16c](https://github.com/GoogleCloudPlatform/pgadapter/commit/d7de16c8adc89403be519642e875e1d456f47195))
* update module github.com/moby/go-archive to v0.3.0 [security] ([#5014](https://github.com/GoogleCloudPlatform/pgadapter/issues/5014)) ([3ad9628](https://github.com/GoogleCloudPlatform/pgadapter/commit/3ad962829a6432b8b6b48a0a012a34d999f45c06))
* update module github.com/moby/moby/api to v1.56.1 ([#4986](https://github.com/GoogleCloudPlatform/pgadapter/issues/4986)) ([b423354](https://github.com/GoogleCloudPlatform/pgadapter/commit/b42335426bd4ba2d7b815c56319aaa30991d42e3))

## [0.56.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.56.0...v0.56.1) (2026-10-01)


### Dependencies

* bump base images for Docker (multiplatform) ([#4983](https://github.com/GoogleCloudPlatform/pgadapter/issues/4983)) ([360a6a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/360a6a853276f452d1f4d1a8ff670207e37179e9))
* update dependency nunit to v5 ([#4978](https://github.com/GoogleCloudPlatform/pgadapter/issues/4978)) ([746b0b0](https://github.com/GoogleCloudPlatform/pgadapter/commit/746b0b0185a64435208a38a333aff31c1d0334e7))

## [0.56.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.55.3...v0.56.0) (2026-10-01)


### Features

* add spanner-pg-connector standalone executable ([#4529](https://github.com/GoogleCloudPlatform/pgadapter/issues/4529)) ([49dfba5](https://github.com/GoogleCloudPlatform/pgadapter/commit/49dfba5104c57ff5c6f1a7de871c3405393d629d))
* add uuid and oid types to pg_type and pg_attribute catalog tables ([#4960](https://github.com/GoogleCloudPlatform/pgadapter/issues/4960)) ([3230801](https://github.com/GoogleCloudPlatform/pgadapter/commit/3230801a978c9661e93ec6da793ed4047ed85877))


### Bug Fixes

* buffer Close messages in extended query protocol ([#4951](https://github.com/GoogleCloudPlatform/pgadapter/issues/4951)) ([bae4584](https://github.com/GoogleCloudPlatform/pgadapter/commit/bae4584e4467051a7525efab9bb931658a1e8c9c))
* cached session settings survived a rollback ([#4872](https://github.com/GoogleCloudPlatform/pgadapter/issues/4872)) ([38ca0a7](https://github.com/GoogleCloudPlatform/pgadapter/commit/38ca0a7718499e9b9144f69148fa53c8a72e5025))
* default session TimeZone to UTC and add default-time-zone startup option ([#4932](https://github.com/GoogleCloudPlatform/pgadapter/issues/4932)) ([8caca40](https://github.com/GoogleCloudPlatform/pgadapter/commit/8caca40e2b16d4799bd370a4e3285db9e54bf1a5))
* do not apply statement_timeout to transaction rollbacks ([#4922](https://github.com/GoogleCloudPlatform/pgadapter/issues/4922)) ([c0d0bfe](https://github.com/GoogleCloudPlatform/pgadapter/commit/c0d0bfe646344f4c96b70d30f991f47541a4fa50))
* do not escape non-ASCII characters in text array output ([#4963](https://github.com/GoogleCloudPlatform/pgadapter/issues/4963)) ([d4f13ec](https://github.com/GoogleCloudPlatform/pgadapter/commit/d4f13ec65ea8569aad9bd834cf5b8f734097ca3b))
* do not override signal handlers in embedded mode and improve --cmd shutdown ([#4896](https://github.com/GoogleCloudPlatform/pgadapter/issues/4896)) ([dd4d781](https://github.com/GoogleCloudPlatform/pgadapter/commit/dd4d781ebe50cf5eac16012c5b187b40b49596cf))
* do not reserve statement name on prepare failure ([#4953](https://github.com/GoogleCloudPlatform/pgadapter/issues/4953)) ([6e6aec9](https://github.com/GoogleCloudPlatform/pgadapter/commit/6e6aec9d49a60de39cdac05de0356d97b133a29e))
* only cache auto-described statements after describe succeeds ([#4926](https://github.com/GoogleCloudPlatform/pgadapter/issues/4926)) ([b5134c6](https://github.com/GoogleCloudPlatform/pgadapter/commit/b5134c6ab362bc04f92061c76ca2e679f7d61ff2))
* only cache completed auto-describe results ([#4915](https://github.com/GoogleCloudPlatform/pgadapter/issues/4915)) ([4d9fe25](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d9fe2529f77b5d9ac6fb9c4b40e33439b6de0a8))
* parse text-format array literals according to PostgreSQL array grammar ([#4964](https://github.com/GoogleCloudPlatform/pgadapter/issues/4964)) ([f8cf906](https://github.com/GoogleCloudPlatform/pgadapter/commit/f8cf906678f94e090dfbc147ee864f0e3824e4f8))
* prevent failed Parse from leaving previous unnamed statement registered ([#4905](https://github.com/GoogleCloudPlatform/pgadapter/issues/4905)) ([819f962](https://github.com/GoogleCloudPlatform/pgadapter/commit/819f962ae5a754a1ffdb8aa9a67d5eaadebf21ae))
* RowDescription length was wrong for non-ASCII column names ([#4871](https://github.com/GoogleCloudPlatform/pgadapter/issues/4871)) ([6de04f3](https://github.com/GoogleCloudPlatform/pgadapter/commit/6de04f3cb703b3c8903bf7cd462090895f36077a))
* support binary encoding of empty arrays ([#4962](https://github.com/GoogleCloudPlatform/pgadapter/issues/4962)) ([7e11a94](https://github.com/GoogleCloudPlatform/pgadapter/commit/7e11a94153789e4a0c0d8c331c6b0f8406f83c85))
* support v-prefixed connector versions and remove slf4j-nop profile ([#4952](https://github.com/GoogleCloudPlatform/pgadapter/issues/4952)) ([d87e0bc](https://github.com/GoogleCloudPlatform/pgadapter/commit/d87e0bc98db5f9b5eee54fec4a79152c0929c42b))
* wait for the emulator before starting PGAdapter ([#4873](https://github.com/GoogleCloudPlatform/pgadapter/issues/4873)) ([1b83562](https://github.com/GoogleCloudPlatform/pgadapter/commit/1b835621a6e6eb27dbb9eae2ec1ed4404ce47bb7))


### Performance Improvements

* cache the two settings that are read for every statement ([#4879](https://github.com/GoogleCloudPlatform/pgadapter/issues/4879)) ([7d99af3](https://github.com/GoogleCloudPlatform/pgadapter/commit/7d99af3bbc3dc86e5048c2e20e24cb25c2bb0898))
* skip analyzeQuery when executing COPY TO WITH HEADER ([#4901](https://github.com/GoogleCloudPlatform/pgadapter/issues/4901)) ([3a62f50](https://github.com/GoogleCloudPlatform/pgadapter/commit/3a62f506e08f64d056638312e802320dfba23657))
* skip trace events when the span does not record them ([#4874](https://github.com/GoogleCloudPlatform/pgadapter/issues/4874)) ([880732d](https://github.com/GoogleCloudPlatform/pgadapter/commit/880732d8aed17ef0739fbc4becc692ca742e588a))
* stop allocating in the per-statement parsing hot path ([#4876](https://github.com/GoogleCloudPlatform/pgadapter/issues/4876)) ([be42a1e](https://github.com/GoogleCloudPlatform/pgadapter/commit/be42a1e1bebaaf9d21635e731f85c679c3c83896))


### Dependencies

* bump base Docker images to latest ([#4980](https://github.com/GoogleCloudPlatform/pgadapter/issues/4980)) ([adc8fee](https://github.com/GoogleCloudPlatform/pgadapter/commit/adc8fee7a7b70657964a81b1f006fa0562aa4baf))
* update actions/setup-java action to v6.0.1 ([#4909](https://github.com/GoogleCloudPlatform/pgadapter/issues/4909)) ([87f13fb](https://github.com/GoogleCloudPlatform/pgadapter/commit/87f13fba17e379e52dbbe1ae8f9961befa86d4ba))
* update alpine docker tag to v3.24.2 ([#4910](https://github.com/GoogleCloudPlatform/pgadapter/issues/4910)) ([f0cfc75](https://github.com/GoogleCloudPlatform/pgadapter/commit/f0cfc75eeff92b60739d29706517ad53fece6b8f))
* update dependency com.fasterxml.jackson.core:jackson-databind to v2.22.3 ([#4930](https://github.com/GoogleCloudPlatform/pgadapter/issues/4930)) ([b06b51c](https://github.com/GoogleCloudPlatform/pgadapter/commit/b06b51c0054e8cd18b073acab323933410138767))
* update dependency connectorx to v0.4.6 ([#4911](https://github.com/GoogleCloudPlatform/pgadapter/issues/4911)) ([dcb41b8](https://github.com/GoogleCloudPlatform/pgadapter/commit/dcb41b8c999451b70338169b3fd82f6a714328c7))
* update dependency coverlet.collector to 10.1.0 ([#4970](https://github.com/GoogleCloudPlatform/pgadapter/issues/4970)) ([f0b2329](https://github.com/GoogleCloudPlatform/pgadapter/commit/f0b2329733fec4e11a92fe708428ff0e12902225))
* update dependency dotnet-sdk to v10 ([#4947](https://github.com/GoogleCloudPlatform/pgadapter/issues/4947)) ([09cc838](https://github.com/GoogleCloudPlatform/pgadapter/commit/09cc83804c2eda5901f1fe5a37ec01cddf2cfef1))
* update dependency google.auth to v2.58.0 ([#4931](https://github.com/GoogleCloudPlatform/pgadapter/issues/4931)) ([44b7304](https://github.com/GoogleCloudPlatform/pgadapter/commit/44b730474aff452707b8705c5dcadde3502210e1))
* update dependency google.auth to v2.58.1 ([#4956](https://github.com/GoogleCloudPlatform/pgadapter/issues/4956)) ([7241709](https://github.com/GoogleCloudPlatform/pgadapter/commit/72417097e5a0de9d7501d5322ffa042132d30509))
* update dependency google.auth to v2.59.0 ([#4974](https://github.com/GoogleCloudPlatform/pgadapter/issues/4974)) ([bd3dae4](https://github.com/GoogleCloudPlatform/pgadapter/commit/bd3dae4c1bd503e3c7ee08743b5fccacf008040d))
* update dependency google.auth to v2.59.1 ([#4977](https://github.com/GoogleCloudPlatform/pgadapter/issues/4977)) ([8fd770c](https://github.com/GoogleCloudPlatform/pgadapter/commit/8fd770ced7fa742f69746fb8fededeb0ab3c11c5))
* update dependency io.opentelemetry:opentelemetry-bom to v1.66.0 ([#4935](https://github.com/GoogleCloudPlatform/pgadapter/issues/4935)) ([5fdf5e6](https://github.com/GoogleCloudPlatform/pgadapter/commit/5fdf5e665f51ca02d9cd400389b9d30e6159250f))
* update dependency microsoft.net.test.sdk to 18.10.1 ([#4936](https://github.com/GoogleCloudPlatform/pgadapter/issues/4936)) ([dbdee50](https://github.com/GoogleCloudPlatform/pgadapter/commit/dbdee504b46ec1218ce7ab09e0f828ae2b63101b))
* update dependency nunit.analyzers to 4.15.0 ([#4937](https://github.com/GoogleCloudPlatform/pgadapter/issues/4937)) ([e90d8be](https://github.com/GoogleCloudPlatform/pgadapter/commit/e90d8bebcef3c8a544cb4114cbd3ff5e8155dc78))
* update dependency org.bouncycastle:bcpkix-jdk18on to v1.86 ([#4938](https://github.com/GoogleCloudPlatform/pgadapter/issues/4938)) ([93fa1a3](https://github.com/GoogleCloudPlatform/pgadapter/commit/93fa1a33791a08761e0697f22c098f295d5bc883))
* update dependency org.bouncycastle:bcutil-jdk18on to v1.86 ([#4940](https://github.com/GoogleCloudPlatform/pgadapter/issues/4940)) ([0af9236](https://github.com/GoogleCloudPlatform/pgadapter/commit/0af923693fa240f6922930295fb8798670ad07bc))
* update dependency org.hibernate.orm:hibernate-core to v7.4.10.final ([#4916](https://github.com/GoogleCloudPlatform/pgadapter/issues/4916)) ([8aafe60](https://github.com/GoogleCloudPlatform/pgadapter/commit/8aafe6060baeab00e73879500650ae6ed9835245))
* update dependency org.hibernate.orm:hibernate-core to v7.4.11.final ([#4968](https://github.com/GoogleCloudPlatform/pgadapter/issues/4968)) ([8d86807](https://github.com/GoogleCloudPlatform/pgadapter/commit/8d86807a44191272ba4eb05053fb33cc26109125))
* update dependency org.hibernate.orm:hibernate-core to v7.4.9.final ([#4912](https://github.com/GoogleCloudPlatform/pgadapter/issues/4912)) ([b29f9de](https://github.com/GoogleCloudPlatform/pgadapter/commit/b29f9deb99d3c17d598b9bc9702fb74c3de5c76b))
* update dependency org.jetbrains.kotlin:kotlin-stdlib-jdk8 to v2.4.20 ([#4850](https://github.com/GoogleCloudPlatform/pgadapter/issues/4850)) ([448b3ad](https://github.com/GoogleCloudPlatform/pgadapter/commit/448b3ad76e508ee74ae72313824832832053f9f6))
* update dependency org.postgresql:r2dbc-postgresql to v1.1.3.release ([#4927](https://github.com/GoogleCloudPlatform/pgadapter/issues/4927)) ([000e914](https://github.com/GoogleCloudPlatform/pgadapter/commit/000e914844131a338fcd6160c97a4f60b942500c))
* update dependency org.slf4j:slf4j-nop to v2.0.20 ([#4939](https://github.com/GoogleCloudPlatform/pgadapter/issues/4939)) ([d497b15](https://github.com/GoogleCloudPlatform/pgadapter/commit/d497b15d9d4ce944d90455f8997090b531a10069))
* update dependency psycopg to v3.3.6 ([#4913](https://github.com/GoogleCloudPlatform/pgadapter/issues/4913)) ([8f00534](https://github.com/GoogleCloudPlatform/pgadapter/commit/8f005342c38db0ce0724827c93ee587f294cc81f))
* update dependency psycopg-binary to v3.3.6 ([#4914](https://github.com/GoogleCloudPlatform/pgadapter/issues/4914)) ([706ccfd](https://github.com/GoogleCloudPlatform/pgadapter/commit/706ccfd440b8158c6918ba447bf3695c3454d34c))
* update dependency pytz to v2026.4 ([#4950](https://github.com/GoogleCloudPlatform/pgadapter/issues/4950)) ([4ce7be7](https://github.com/GoogleCloudPlatform/pgadapter/commit/4ce7be75532e41424c0449e09ead5cc178757a35))
* update dependency ruby to v4.0.7 ([#4917](https://github.com/GoogleCloudPlatform/pgadapter/issues/4917)) ([0d8c0e4](https://github.com/GoogleCloudPlatform/pgadapter/commit/0d8c0e4e362e8498e675158e56e454ef35f5547e))
* update dependency sqlalchemy to v2.0.54 ([#4918](https://github.com/GoogleCloudPlatform/pgadapter/issues/4918)) ([97b7c62](https://github.com/GoogleCloudPlatform/pgadapter/commit/97b7c62e67688ed22ffc26061313443ca5559a78))
* update dependency ubuntu to v26 ([#4966](https://github.com/GoogleCloudPlatform/pgadapter/issues/4966)) ([b0c4e1b](https://github.com/GoogleCloudPlatform/pgadapter/commit/b0c4e1b7da125f26f33ad1163c4aea3668dfba83))
* update mirror.gcr.io/library/alpine docker tag to v3.24 ([#4941](https://github.com/GoogleCloudPlatform/pgadapter/issues/4941)) ([2797d4c](https://github.com/GoogleCloudPlatform/pgadapter/commit/2797d4ccf09cea58bbdd00e7bb00f35faa04759c))
* update module cloud.google.com/go/spanner to v1.95.1 ([#4919](https://github.com/GoogleCloudPlatform/pgadapter/issues/4919)) ([35f12b6](https://github.com/GoogleCloudPlatform/pgadapter/commit/35f12b6f25e0635e4e81b773d04c731a605cf59f))
* update module github.com/golang-migrate/migrate/v4 to v4.20.1 ([#4862](https://github.com/GoogleCloudPlatform/pgadapter/issues/4862)) ([b284e97](https://github.com/GoogleCloudPlatform/pgadapter/commit/b284e977fba6c2e08fa10d8b6e688fdd28c9952f))
* update module github.com/googlecloudplatform/pgadapter/wrappers/golang to v0.55.3 ([#4855](https://github.com/GoogleCloudPlatform/pgadapter/issues/4855)) ([516a443](https://github.com/GoogleCloudPlatform/pgadapter/commit/516a443833b1930d6e240071d7dde5a628b70cfc))
* update module github.com/jackc/pgx/v5 to v5.11.0 ([#4859](https://github.com/GoogleCloudPlatform/pgadapter/issues/4859)) ([0711300](https://github.com/GoogleCloudPlatform/pgadapter/commit/0711300650e25aa1353f7652c531eea0fb2be772))
* update module github.com/montanaflynn/stats to v0.12.7 ([#4920](https://github.com/GoogleCloudPlatform/pgadapter/issues/4920)) ([4d64ace](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d64ace266adda4b150e98f8a3b74ec8c06e7ead))
* update module golang.org/x/oauth2 to v0.37.0 ([#4861](https://github.com/GoogleCloudPlatform/pgadapter/issues/4861)) ([9cc22b7](https://github.com/GoogleCloudPlatform/pgadapter/commit/9cc22b71f01e3fd1ce9f1d917559cf02f883b0eb))
* update module google.golang.org/api to v0.299.0 ([#4942](https://github.com/GoogleCloudPlatform/pgadapter/issues/4942)) ([599a0b3](https://github.com/GoogleCloudPlatform/pgadapter/commit/599a0b3b466fbdb08048adea9a59a058710eeb27))
* update ruby/setup-ruby action to v1.326.0 ([#4943](https://github.com/GoogleCloudPlatform/pgadapter/issues/4943)) ([5950b93](https://github.com/GoogleCloudPlatform/pgadapter/commit/5950b9384d42f8217a16ea258cb06465ecdeb399))
* update ruby/setup-ruby action to v1.327.0 ([#4958](https://github.com/GoogleCloudPlatform/pgadapter/issues/4958)) ([5f35c68](https://github.com/GoogleCloudPlatform/pgadapter/commit/5f35c68c29ecff7924d0a053fb638cb3703a7ab5))


### Documentation

* add Spanner PG Connector (spgc) section to README ([#4971](https://github.com/GoogleCloudPlatform/pgadapter/issues/4971)) ([bfb717b](https://github.com/GoogleCloudPlatform/pgadapter/commit/bfb717b5315174ccb0cfa1ebb219cee1b4af5044))

## [0.55.3](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.55.2...v0.55.3) (2026-09-07)


### Performance Improvements

* write remaining data types directly to the stream ([#4840](https://github.com/GoogleCloudPlatform/pgadapter/issues/4840)) ([96c71ef](https://github.com/GoogleCloudPlatform/pgadapter/commit/96c71ef9d8b3b97b1e8a41f701520b182d464774))


### Dependencies

* bump base Docker image versions ([#4851](https://github.com/GoogleCloudPlatform/pgadapter/issues/4851)) ([cc4a480](https://github.com/GoogleCloudPlatform/pgadapter/commit/cc4a480f97da7a149bab6e659cde4c085e673514))
* update dependency @prisma/adapter-pg to v7.10.0 ([#4829](https://github.com/GoogleCloudPlatform/pgadapter/issues/4829)) ([365cdc0](https://github.com/GoogleCloudPlatform/pgadapter/commit/365cdc0626db35c9269e154c563cbf6649ac05ec))
* update dependency @prisma/client to v7.10.0 ([#4830](https://github.com/GoogleCloudPlatform/pgadapter/issues/4830)) ([a354150](https://github.com/GoogleCloudPlatform/pgadapter/commit/a354150688f9d78ca85f3f248ea4192d41161093))
* update dependency com.fasterxml.jackson.core:jackson-databind to v2.22.2 ([#4755](https://github.com/GoogleCloudPlatform/pgadapter/issues/4755)) ([81f48a1](https://github.com/GoogleCloudPlatform/pgadapter/commit/81f48a191bd672324b8ec010d622d6ec47784977))
* update dependency google.auth to v2.57.0 ([#4832](https://github.com/GoogleCloudPlatform/pgadapter/issues/4832)) ([0585fc2](https://github.com/GoogleCloudPlatform/pgadapter/commit/0585fc23822ba322448365713cebb3547e964934))
* update dependency google.auth to v2.57.1 ([#4839](https://github.com/GoogleCloudPlatform/pgadapter/issues/4839)) ([e49790d](https://github.com/GoogleCloudPlatform/pgadapter/commit/e49790d37040c3119507ae8b6d5c7815756f959e))
* update dependency gunicorn to v26.1.0 ([#4758](https://github.com/GoogleCloudPlatform/pgadapter/issues/4758)) ([c3c60b0](https://github.com/GoogleCloudPlatform/pgadapter/commit/c3c60b06eee03b8fdc90594f26ca55a7f8ab0415))
* update dependency gunicorn to v26.2.0 ([#4833](https://github.com/GoogleCloudPlatform/pgadapter/issues/4833)) ([f526a6b](https://github.com/GoogleCloudPlatform/pgadapter/commit/f526a6bfefbd687cde74052abbe599582955bef4))
* update dependency microsoft.net.test.sdk to 18.9.0 ([#4744](https://github.com/GoogleCloudPlatform/pgadapter/issues/4744)) ([b3c6179](https://github.com/GoogleCloudPlatform/pgadapter/commit/b3c617941863121464f373b99ba7d1e4cb31ad2c))
* update dependency nunit3testadapter to 6.3.0 ([#4834](https://github.com/GoogleCloudPlatform/pgadapter/issues/4834)) ([6e0663e](https://github.com/GoogleCloudPlatform/pgadapter/commit/6e0663e03d1f6d7b80e7a2d50987a2e6309ad4fb))
* update dependency org.springframework.boot:spring-boot-dependencies to v4.1.1 ([#4769](https://github.com/GoogleCloudPlatform/pgadapter/issues/4769)) ([91ac478](https://github.com/GoogleCloudPlatform/pgadapter/commit/91ac4780aed301cd41e69dc5313bc62ac7658e23))
* update dependency org.springframework.boot:spring-boot-starter-parent to v4.1.1 ([#4770](https://github.com/GoogleCloudPlatform/pgadapter/issues/4770)) ([d801642](https://github.com/GoogleCloudPlatform/pgadapter/commit/d8016423c9e4aa1b7fe19047bb02885e702b976c))
* update dependency prisma to v7.10.0 ([#4835](https://github.com/GoogleCloudPlatform/pgadapter/issues/4835)) ([cb58740](https://github.com/GoogleCloudPlatform/pgadapter/commit/cb58740f7ac7d7ffaa7ea5fa7dfadf84527c4068))
* update dependency psycopg to v3.3.5 ([#4823](https://github.com/GoogleCloudPlatform/pgadapter/issues/4823)) ([24ef9f9](https://github.com/GoogleCloudPlatform/pgadapter/commit/24ef9f9100b24dea1f58f2fdd14d5910512fa5dc))
* update dependency psycopg-binary to v3.3.5 ([#4824](https://github.com/GoogleCloudPlatform/pgadapter/issues/4824)) ([4b5f8ab](https://github.com/GoogleCloudPlatform/pgadapter/commit/4b5f8ab89cd0ea9701cda15a58e939ea13f81d7c))
* update dependency sqlalchemy to v2.0.52 ([#4732](https://github.com/GoogleCloudPlatform/pgadapter/issues/4732)) ([f90887a](https://github.com/GoogleCloudPlatform/pgadapter/commit/f90887a6652d081c477eb407cd54222b8219d9c2))
* update dependency testcontainers to 4.14.0 ([#4745](https://github.com/GoogleCloudPlatform/pgadapter/issues/4745)) ([9cfa4d2](https://github.com/GoogleCloudPlatform/pgadapter/commit/9cfa4d2ed3afb60612525477b4d9b4804ed8ac3e))
* update dependency testcontainers to 4.15.0 ([#4849](https://github.com/GoogleCloudPlatform/pgadapter/issues/4849)) ([b909233](https://github.com/GoogleCloudPlatform/pgadapter/commit/b9092338901abee02f8465d9ea31eba5d334c821))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v580 ([#4731](https://github.com/GoogleCloudPlatform/pgadapter/issues/4731)) ([95819b8](https://github.com/GoogleCloudPlatform/pgadapter/commit/95819b83a50b3012f1e072e086fd17d092b78bff))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v581 ([#4759](https://github.com/GoogleCloudPlatform/pgadapter/issues/4759)) ([44a9796](https://github.com/GoogleCloudPlatform/pgadapter/commit/44a9796aa07eab54118683ae1cedc5e6aa4c74db))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v583 ([#4844](https://github.com/GoogleCloudPlatform/pgadapter/issues/4844)) ([912ba84](https://github.com/GoogleCloudPlatform/pgadapter/commit/912ba84e1c87e2bcb07e46960c7ff50cab2795f7))
* update go toolchain directive to v1.26.6 ([#4734](https://github.com/GoogleCloudPlatform/pgadapter/issues/4734)) ([e0e23bf](https://github.com/GoogleCloudPlatform/pgadapter/commit/e0e23bfcfde33b0a967896b7c34ea0a6e66e5e82))
* update go toolchain directive to v1.27.1 ([#4743](https://github.com/GoogleCloudPlatform/pgadapter/issues/4743)) ([45947f2](https://github.com/GoogleCloudPlatform/pgadapter/commit/45947f2e4c1f925537d26c90a8cc1a2d3a938f86))
* update golang docker tag ([#4735](https://github.com/GoogleCloudPlatform/pgadapter/issues/4735)) ([2f8412b](https://github.com/GoogleCloudPlatform/pgadapter/commit/2f8412b65f22edea44e98ff14c352cde368df09b))
* update junixsocket.version to v2.11.1 ([#4825](https://github.com/GoogleCloudPlatform/pgadapter/issues/4825)) ([84181cd](https://github.com/GoogleCloudPlatform/pgadapter/commit/84181cdd8192e9d7d49a57e5400ba7868f5502f3))
* update module cloud.google.com/go/spanner to v1.95.0 ([#4836](https://github.com/GoogleCloudPlatform/pgadapter/issues/4836)) ([aff864b](https://github.com/GoogleCloudPlatform/pgadapter/commit/aff864b3d362e97c7dce904b2bbdb62a55a2d660))
* update module github.com/googlecloudplatform/pgadapter/wrappers/golang to v0.55.2 ([#4723](https://github.com/GoogleCloudPlatform/pgadapter/issues/4723)) ([f49bd1b](https://github.com/GoogleCloudPlatform/pgadapter/commit/f49bd1bfa3c7271c7c8b0789073bf6a8fcf29701))
* update module github.com/moby/moby/api to v1.56.0 ([#4837](https://github.com/GoogleCloudPlatform/pgadapter/issues/4837)) ([1fb5941](https://github.com/GoogleCloudPlatform/pgadapter/commit/1fb59414ec46131cef883e6dfc5eb6479337b2b1))
* update module github.com/montanaflynn/stats to v0.12.4 ([#4756](https://github.com/GoogleCloudPlatform/pgadapter/issues/4756)) ([4d006ce](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d006ce484d5ce3a65fda2d34d991b61496bd1cd))
* update module github.com/montanaflynn/stats to v0.12.5 ([#4826](https://github.com/GoogleCloudPlatform/pgadapter/issues/4826)) ([ac46117](https://github.com/GoogleCloudPlatform/pgadapter/commit/ac46117c81b158a456fded7e095dabe241667113))
* update module google.golang.org/api to v0.293.0 ([#4733](https://github.com/GoogleCloudPlatform/pgadapter/issues/4733)) ([84b55f5](https://github.com/GoogleCloudPlatform/pgadapter/commit/84b55f5eb9a2b98f7b95bdff9880ed3ac3fda9fc))
* update module google.golang.org/api to v0.297.0 ([#4838](https://github.com/GoogleCloudPlatform/pgadapter/issues/4838)) ([ca993ed](https://github.com/GoogleCloudPlatform/pgadapter/commit/ca993ed1586ffbf2f2fe1e7df3ee542c7b9f395d))
* update spring-boot.version to v4.1.1 ([#4772](https://github.com/GoogleCloudPlatform/pgadapter/issues/4772)) ([5baabda](https://github.com/GoogleCloudPlatform/pgadapter/commit/5baabdaa1f8474e377b05f43dc8745a6cbf272b1))

## [0.55.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.55.1...v0.55.2) (2026-08-11)


### Dependencies

* update actions/setup-dotnet action to v6 ([#4632](https://github.com/GoogleCloudPlatform/pgadapter/issues/4632)) ([c6fa761](https://github.com/GoogleCloudPlatform/pgadapter/commit/c6fa761f62d3bdeaedaf6032342605f72a755c96))
* update actions/setup-go action to v7 ([#4633](https://github.com/GoogleCloudPlatform/pgadapter/issues/4633)) ([ac01d88](https://github.com/GoogleCloudPlatform/pgadapter/commit/ac01d88de429e3d0f70aebb70ff9454f177c799d))
* update actions/setup-node action to v7 ([#4625](https://github.com/GoogleCloudPlatform/pgadapter/issues/4625)) ([49f1b4d](https://github.com/GoogleCloudPlatform/pgadapter/commit/49f1b4d3a9b788de2027868a60e5d8faa97bfbd0))
* update actions/setup-python action to v7 ([#4638](https://github.com/GoogleCloudPlatform/pgadapter/issues/4638)) ([48eaf6f](https://github.com/GoogleCloudPlatform/pgadapter/commit/48eaf6f7827bd69e42b716830015e0ce22e9a399))
* update dependency @prisma/adapter-pg to v7.9.0 ([#4640](https://github.com/GoogleCloudPlatform/pgadapter/issues/4640)) ([ede3b9c](https://github.com/GoogleCloudPlatform/pgadapter/commit/ede3b9c29180f9425f9a58f51d89e8cc4baf9824))
* update dependency @prisma/adapter-pg to v7.9.1 ([#4660](https://github.com/GoogleCloudPlatform/pgadapter/issues/4660)) ([aed30ff](https://github.com/GoogleCloudPlatform/pgadapter/commit/aed30ff0fa08ab1a271137860450315f9ad263f1))
* update dependency @prisma/client to v7.9.0 ([#4641](https://github.com/GoogleCloudPlatform/pgadapter/issues/4641)) ([b846e56](https://github.com/GoogleCloudPlatform/pgadapter/commit/b846e5658167c483462d609ca0c5aa571237bd3f))
* update dependency @prisma/client to v7.9.1 ([#4661](https://github.com/GoogleCloudPlatform/pgadapter/issues/4661)) ([19b8a61](https://github.com/GoogleCloudPlatform/pgadapter/commit/19b8a61b48a47730587d68991853babe49d568ef))
* update dependency com.fasterxml.jackson.core:jackson-databind to v2.22.1 ([#4595](https://github.com/GoogleCloudPlatform/pgadapter/issues/4595)) ([6817c59](https://github.com/GoogleCloudPlatform/pgadapter/commit/6817c59f313cc3c9f667f04356b7f85812efd047))
* update dependency com.google.cloud.tools:jib-maven-plugin to v3.5.2 ([#4629](https://github.com/GoogleCloudPlatform/pgadapter/issues/4629)) ([fb72bc7](https://github.com/GoogleCloudPlatform/pgadapter/commit/fb72bc79119ae5a335fc07e4c8ef5dfe6afd7891))
* update dependency django to v5.2.16 ([#4588](https://github.com/GoogleCloudPlatform/pgadapter/issues/4588)) ([0ccd6b7](https://github.com/GoogleCloudPlatform/pgadapter/commit/0ccd6b7002d2cacde1074f1679c529c5ae02ebc7))
* update dependency django to v5.2.17 ([#4712](https://github.com/GoogleCloudPlatform/pgadapter/issues/4712)) ([586dfd0](https://github.com/GoogleCloudPlatform/pgadapter/commit/586dfd05c572a2d7eae6061e01ab0bebbc736638))
* update dependency go to v1.26.5 ([#4597](https://github.com/GoogleCloudPlatform/pgadapter/issues/4597)) ([93c71fd](https://github.com/GoogleCloudPlatform/pgadapter/commit/93c71fd12390dce3af537ab82a16c4745a3e1ed8))
* update dependency google.auth to v2.55.2 ([#4590](https://github.com/GoogleCloudPlatform/pgadapter/issues/4590)) ([8518393](https://github.com/GoogleCloudPlatform/pgadapter/commit/8518393226d069d59e0fa1fead0c5c2fa77a77eb))
* update dependency google.auth to v2.56.0 ([#4622](https://github.com/GoogleCloudPlatform/pgadapter/issues/4622)) ([4f65c16](https://github.com/GoogleCloudPlatform/pgadapter/commit/4f65c1621e123680d78652b304fbf62b7d374f3c))
* update dependency google.auth to v2.56.1 ([#4642](https://github.com/GoogleCloudPlatform/pgadapter/issues/4642)) ([04cd9ea](https://github.com/GoogleCloudPlatform/pgadapter/commit/04cd9eaecba86afc744ffe0fc202cec8d63a8b07))
* update dependency google.auth to v2.56.2 ([#4644](https://github.com/GoogleCloudPlatform/pgadapter/issues/4644)) ([2c69dfa](https://github.com/GoogleCloudPlatform/pgadapter/commit/2c69dfa79f3eb1826701a3569e82095f344517b8))
* update dependency google.auth to v2.56.3 ([#4713](https://github.com/GoogleCloudPlatform/pgadapter/issues/4713)) ([09b8bfe](https://github.com/GoogleCloudPlatform/pgadapter/commit/09b8bfea287f08aff9a3934bf45c0dc00cb3ab29))
* update dependency microsoft.net.test.sdk to 18.8.1 ([#4627](https://github.com/GoogleCloudPlatform/pgadapter/issues/4627)) ([f97febe](https://github.com/GoogleCloudPlatform/pgadapter/commit/f97febe54c456019a2c9947557bedc50a4931326))
* update dependency org.bouncycastle:bcpkix-jdk18on to v1.85 ([#4619](https://github.com/GoogleCloudPlatform/pgadapter/issues/4619)) ([c55d222](https://github.com/GoogleCloudPlatform/pgadapter/commit/c55d222f76b2890a92939b6f453f60945b6bd2f6))
* update dependency org.bouncycastle:bcprov-jdk18on to v1.85.2 ([#4721](https://github.com/GoogleCloudPlatform/pgadapter/issues/4721)) ([af4ebd2](https://github.com/GoogleCloudPlatform/pgadapter/commit/af4ebd2a53c9c6977aff286ac7555e55e940f1ab))
* update dependency org.hibernate.orm:hibernate-core to v7.4.4.final ([#4582](https://github.com/GoogleCloudPlatform/pgadapter/issues/4582)) ([7bfe8f0](https://github.com/GoogleCloudPlatform/pgadapter/commit/7bfe8f036a0e00c86154a1cb60f2bc6048e76a4e))
* update dependency org.hibernate.orm:hibernate-core to v7.4.5.final ([#4618](https://github.com/GoogleCloudPlatform/pgadapter/issues/4618)) ([2e6578b](https://github.com/GoogleCloudPlatform/pgadapter/commit/2e6578bd828ae6ab6ca3076f2573c32f5824684c))
* update dependency org.jetbrains.kotlin:kotlin-stdlib-jdk8 to v2.4.10 ([#4626](https://github.com/GoogleCloudPlatform/pgadapter/issues/4626)) ([6d6cb8d](https://github.com/GoogleCloudPlatform/pgadapter/commit/6d6cb8ddc5ea803bf227d5f9392e281c1579ac8d))
* update dependency org.postgresql:postgresql to v42.7.13 ([#4585](https://github.com/GoogleCloudPlatform/pgadapter/issues/4585)) ([ccb1b6a](https://github.com/GoogleCloudPlatform/pgadapter/commit/ccb1b6a4ec590b42daba4063cd6ba59345140147))
* update dependency prisma to v7.9.0 ([#4639](https://github.com/GoogleCloudPlatform/pgadapter/issues/4639)) ([24236c9](https://github.com/GoogleCloudPlatform/pgadapter/commit/24236c96b36108c389438f33f9c062bc8fb93516))
* update dependency prisma to v7.9.1 ([#4662](https://github.com/GoogleCloudPlatform/pgadapter/issues/4662)) ([bcf7e21](https://github.com/GoogleCloudPlatform/pgadapter/commit/bcf7e2141be4a747c41ef2c6ef3696742718e500))
* update dependency pytz to v2026.3 ([#4653](https://github.com/GoogleCloudPlatform/pgadapter/issues/4653)) ([c2488c3](https://github.com/GoogleCloudPlatform/pgadapter/commit/c2488c35b6985bc0d07b7b641d654abe1bc2782e))
* update dependency pytz to v2026.3.post1 ([#4654](https://github.com/GoogleCloudPlatform/pgadapter/issues/4654)) ([564c45b](https://github.com/GoogleCloudPlatform/pgadapter/commit/564c45b41b422b3f313f83971cd41a3b682c83ec))
* update dependency ruby to v4.0.6 ([#4624](https://github.com/GoogleCloudPlatform/pgadapter/issues/4624)) ([d6a2e90](https://github.com/GoogleCloudPlatform/pgadapter/commit/d6a2e90db69ae70e5b674a05f1b28914968d7fe8))
* update dependency testcontainers to v4.15.0 ([#4649](https://github.com/GoogleCloudPlatform/pgadapter/issues/4649)) ([4e98cc6](https://github.com/GoogleCloudPlatform/pgadapter/commit/4e98cc684b45364c4821bb478f626f00a5e853b4))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v575.0.1 ([#4608](https://github.com/GoogleCloudPlatform/pgadapter/issues/4608)) ([2b8810c](https://github.com/GoogleCloudPlatform/pgadapter/commit/2b8810ce3707d57126d72de9f87cc6403dabc113))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v576 ([#4630](https://github.com/GoogleCloudPlatform/pgadapter/issues/4630)) ([aa6583a](https://github.com/GoogleCloudPlatform/pgadapter/commit/aa6583a4ff587a3f554e014635b9f7554749fbec))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v577 ([#4643](https://github.com/GoogleCloudPlatform/pgadapter/issues/4643)) ([a14d256](https://github.com/GoogleCloudPlatform/pgadapter/commit/a14d2562340880561d4a7c838d37498fd20bab4e))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v579 ([#4717](https://github.com/GoogleCloudPlatform/pgadapter/issues/4717)) ([0e437ef](https://github.com/GoogleCloudPlatform/pgadapter/commit/0e437ef8dde36132bf84127226d6f38c261d915e))
* update go toolchain directive to v1.26.5 ([#4592](https://github.com/GoogleCloudPlatform/pgadapter/issues/4592)) ([bef064d](https://github.com/GoogleCloudPlatform/pgadapter/commit/bef064dbc1467845dfbd65e19d2edbd46f580a22))
* update golang docker tag to v1.26.5 ([#4596](https://github.com/GoogleCloudPlatform/pgadapter/issues/4596)) ([957a353](https://github.com/GoogleCloudPlatform/pgadapter/commit/957a3538db764e3bdddba45b9fc3afb175980715))
* update junixsocket.version to v2.11.0 ([#4715](https://github.com/GoogleCloudPlatform/pgadapter/issues/4715)) ([036b6a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/036b6a834b4398b21b94673fda43b7a6781b1c66))
* update module cloud.google.com/go/spanner to v1.93.0 ([#4631](https://github.com/GoogleCloudPlatform/pgadapter/issues/4631)) ([7a829ad](https://github.com/GoogleCloudPlatform/pgadapter/commit/7a829ad3ab8f0af9ea1f1e72e183b6d0e687e3a3))
* update module cloud.google.com/go/spanner to v1.94.0 ([#4669](https://github.com/GoogleCloudPlatform/pgadapter/issues/4669)) ([0f1795a](https://github.com/GoogleCloudPlatform/pgadapter/commit/0f1795ad7558424c1efc9ff45eaaa2fd271b48fd))
* update module github.com/googlecloudplatform/pgadapter/wrappers/golang to v0.55.1 ([#4581](https://github.com/GoogleCloudPlatform/pgadapter/issues/4581)) ([98ed090](https://github.com/GoogleCloudPlatform/pgadapter/commit/98ed09049786f4f3a2d7907a39e674c0698fd3e5))
* update module github.com/montanaflynn/stats to v0.10.0 ([#4617](https://github.com/GoogleCloudPlatform/pgadapter/issues/4617)) ([3fda6b1](https://github.com/GoogleCloudPlatform/pgadapter/commit/3fda6b1a7874435b29d8e02d7e4a6ec35f6bf333))
* update module github.com/montanaflynn/stats to v0.11.0 ([#4623](https://github.com/GoogleCloudPlatform/pgadapter/issues/4623)) ([d31c069](https://github.com/GoogleCloudPlatform/pgadapter/commit/d31c0698f7b8d5e97b973ca94fe702c7ebd1675b))
* update module github.com/montanaflynn/stats to v0.12.1 ([#4634](https://github.com/GoogleCloudPlatform/pgadapter/issues/4634)) ([d088665](https://github.com/GoogleCloudPlatform/pgadapter/commit/d088665080fd192e24db90b8dc0143448d0698d0))
* update module github.com/montanaflynn/stats to v0.12.2 ([#4637](https://github.com/GoogleCloudPlatform/pgadapter/issues/4637)) ([d297d90](https://github.com/GoogleCloudPlatform/pgadapter/commit/d297d9030acd637b5bab1fd45db356aef0151e55))
* update module github.com/montanaflynn/stats to v0.12.3 ([#4718](https://github.com/GoogleCloudPlatform/pgadapter/issues/4718)) ([c8732d0](https://github.com/GoogleCloudPlatform/pgadapter/commit/c8732d0e14d3e072240fefb9c5f04e47a3a99be4))
* update module github.com/testcontainers/testcontainers-go to v0.44.0 ([#4716](https://github.com/GoogleCloudPlatform/pgadapter/issues/4716)) ([0151642](https://github.com/GoogleCloudPlatform/pgadapter/commit/015164226b944667937345f689b68e041817d1aa))
* update module google.golang.org/api to v0.287.1 ([#4593](https://github.com/GoogleCloudPlatform/pgadapter/issues/4593)) ([bfcdf25](https://github.com/GoogleCloudPlatform/pgadapter/commit/bfcdf25950b4205672510f29f7840d86d8597f0f))
* update module google.golang.org/api to v0.288.0 ([#4615](https://github.com/GoogleCloudPlatform/pgadapter/issues/4615)) ([31a09df](https://github.com/GoogleCloudPlatform/pgadapter/commit/31a09dfa89b74a8a70b7f0fbe698729c51f9f348))
* update module google.golang.org/api to v0.289.0 ([#4635](https://github.com/GoogleCloudPlatform/pgadapter/issues/4635)) ([d192d88](https://github.com/GoogleCloudPlatform/pgadapter/commit/d192d88246247543392b835edb78454a9b630cee))
* update module google.golang.org/api to v0.290.0 ([#4647](https://github.com/GoogleCloudPlatform/pgadapter/issues/4647)) ([22368b8](https://github.com/GoogleCloudPlatform/pgadapter/commit/22368b8c2ff0a0c6b89fc557a502170dea98e1e4))
* update module google.golang.org/api to v0.292.0 ([#4719](https://github.com/GoogleCloudPlatform/pgadapter/issues/4719)) ([dab7710](https://github.com/GoogleCloudPlatform/pgadapter/commit/dab77107d5832f665bb2b27cd3982bea6a046033))

## [0.55.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.55.0...v0.55.1) (2026-07-03)


### Dependencies

* update dcarbone/install-jq-action action to v4 ([#4550](https://github.com/GoogleCloudPlatform/pgadapter/issues/4550)) ([885fc89](https://github.com/GoogleCloudPlatform/pgadapter/commit/885fc895d730f52b96da400ebd27ae77faa8522e))
* update dependency @types/node to v26 ([#4525](https://github.com/GoogleCloudPlatform/pgadapter/issues/4525)) ([84147e5](https://github.com/GoogleCloudPlatform/pgadapter/commit/84147e5799159bb0d43167ec07734159ea924357))
* update dependency google.auth to v2.55.1 ([#4554](https://github.com/GoogleCloudPlatform/pgadapter/issues/4554)) ([e36f0ce](https://github.com/GoogleCloudPlatform/pgadapter/commit/e36f0cea90b65852c7f261d90b37a577688ac641))
* update dependency microsoft.net.test.sdk to 18.7.0 ([#4548](https://github.com/GoogleCloudPlatform/pgadapter/issues/4548)) ([ba66cb9](https://github.com/GoogleCloudPlatform/pgadapter/commit/ba66cb9fd03c6a76c6a7431eb5168c4f234f54c4))
* update dependency org.hibernate.orm:hibernate-core to v7.4.3.final ([#4558](https://github.com/GoogleCloudPlatform/pgadapter/issues/4558)) ([6d109cc](https://github.com/GoogleCloudPlatform/pgadapter/commit/6d109ccdcfc3f6fa81b5c2ba97082e34eae4d13d))
* update dependency org.postgresql:postgresql to v42.7.12 ([#4570](https://github.com/GoogleCloudPlatform/pgadapter/issues/4570)) ([e371bc5](https://github.com/GoogleCloudPlatform/pgadapter/commit/e371bc5b5cd2833314422bf743b47b31e266b174))
* update dependency org.postgresql:r2dbc-postgresql to v1.1.2.release ([#4540](https://github.com/GoogleCloudPlatform/pgadapter/issues/4540)) ([90cdadf](https://github.com/GoogleCloudPlatform/pgadapter/commit/90cdadf97cb86febea1d59dde6d8df277ce7b331))
* update dependency testcontainers to 4.13.0 ([#4577](https://github.com/GoogleCloudPlatform/pgadapter/issues/4577)) ([e254b28](https://github.com/GoogleCloudPlatform/pgadapter/commit/e254b285f645b53be15f11e5e87487517b3e379d))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v574 ([#4549](https://github.com/GoogleCloudPlatform/pgadapter/issues/4549)) ([d546c60](https://github.com/GoogleCloudPlatform/pgadapter/commit/d546c60bd9219be9c6a30b4819d8b766d7de34f5))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v575 ([#4572](https://github.com/GoogleCloudPlatform/pgadapter/issues/4572)) ([ce03050](https://github.com/GoogleCloudPlatform/pgadapter/commit/ce03050a7525ae3d4fcff863468010c07874bb3d))
* update module github.com/googlecloudplatform/pgadapter/wrappers/golang to v0.55.0 ([#4543](https://github.com/GoogleCloudPlatform/pgadapter/issues/4543)) ([dc23672](https://github.com/GoogleCloudPlatform/pgadapter/commit/dc23672386b3146ee3f0d1283a69eee68ea4be68))
* update module google.golang.org/api to v0.286.0 ([#4546](https://github.com/GoogleCloudPlatform/pgadapter/issues/4546)) ([25f27f8](https://github.com/GoogleCloudPlatform/pgadapter/commit/25f27f800be246c8b07783f55599c3c15821ca60))
* update module google.golang.org/api to v0.287.0 ([#4571](https://github.com/GoogleCloudPlatform/pgadapter/issues/4571)) ([9262793](https://github.com/GoogleCloudPlatform/pgadapter/commit/9262793bdba6d3714efea610d3694441ccc63661))
* update module gorm.io/gorm to v1.31.2 ([#4551](https://github.com/GoogleCloudPlatform/pgadapter/issues/4551)) ([4b5d35f](https://github.com/GoogleCloudPlatform/pgadapter/commit/4b5d35f196a1c548953404128ada78b98a57dcf7))
* update opentelemetry.exporter.version to v0.37.0 ([#4557](https://github.com/GoogleCloudPlatform/pgadapter/issues/4557)) ([b1d859c](https://github.com/GoogleCloudPlatform/pgadapter/commit/b1d859c7d8bbf9a80170b768948252284edc3c31))

## [0.55.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.54.1...v0.55.0) (2026-06-22)


### Features

* disable described statement cache timeout by default ([#4409](https://github.com/GoogleCloudPlatform/pgadapter/issues/4409)) ([d476689](https://github.com/GoogleCloudPlatform/pgadapter/commit/d476689dc22670ee227fe65714d1fa849d761ab7))
* Drizzle support for data operations ([#4505](https://github.com/GoogleCloudPlatform/pgadapter/issues/4505)) ([51281a2](https://github.com/GoogleCloudPlatform/pgadapter/commit/51281a28b87bd7d962f8c02676e52577ee4b0764))


### Bug Fixes

* uuid[] param values were sent as text[] to Spanner ([#4457](https://github.com/GoogleCloudPlatform/pgadapter/issues/4457)) ([4771533](https://github.com/GoogleCloudPlatform/pgadapter/commit/47715331b7e7ca946303c0f57963d2f299ef6f82))


### Dependencies

* update actions/checkout action to v7 ([#4514](https://github.com/GoogleCloudPlatform/pgadapter/issues/4514)) ([6f123c5](https://github.com/GoogleCloudPlatform/pgadapter/commit/6f123c5607ada0909088897dc3273e3068c255c0))
* update alpine docker tag ([#4479](https://github.com/GoogleCloudPlatform/pgadapter/issues/4479)) ([654bc24](https://github.com/GoogleCloudPlatform/pgadapter/commit/654bc24e98145947cfa6007baf57ddc3bec5b32f))
* update alpine docker tag to v3.24.1 ([#4507](https://github.com/GoogleCloudPlatform/pgadapter/issues/4507)) ([a843970](https://github.com/GoogleCloudPlatform/pgadapter/commit/a8439706043fe6d93f21268355884454e3ef1d8c))
* update dependency coverlet.collector to 10.0.1 ([#4461](https://github.com/GoogleCloudPlatform/pgadapter/issues/4461)) ([76b0b3e](https://github.com/GoogleCloudPlatform/pgadapter/commit/76b0b3e2db1de28171422d2e2619d208f6ae4651))
* update dependency django to v5.2.14 [security] ([#4420](https://github.com/GoogleCloudPlatform/pgadapter/issues/4420)) ([a0dbacd](https://github.com/GoogleCloudPlatform/pgadapter/commit/a0dbacd91d7a7523949de47f5a2eae8de653a153))
* update dependency django to v5.2.15 ([#4464](https://github.com/GoogleCloudPlatform/pgadapter/issues/4464)) ([1203c29](https://github.com/GoogleCloudPlatform/pgadapter/commit/1203c2939b4b7b0e3d8458d6c0ceebef3ca17f93))
* update dependency google.auth to v2.54.0 ([#4480](https://github.com/GoogleCloudPlatform/pgadapter/issues/4480)) ([fa30332](https://github.com/GoogleCloudPlatform/pgadapter/commit/fa30332e9f9a055bcb041f0b34be9ea3d07633e0))
* update dependency google.auth to v2.55.0 ([#4508](https://github.com/GoogleCloudPlatform/pgadapter/issues/4508)) ([f08b4ac](https://github.com/GoogleCloudPlatform/pgadapter/commit/f08b4acc9bc976fa5d14c48bfc15e597c27c9de8))
* update dependency gunicorn to v26 ([#4493](https://github.com/GoogleCloudPlatform/pgadapter/issues/4493)) ([fc8720b](https://github.com/GoogleCloudPlatform/pgadapter/commit/fc8720beeaa06395997801a747544ae67f094e8b))
* update dependency io.opentelemetry:opentelemetry-bom to v1.63.0 ([#4481](https://github.com/GoogleCloudPlatform/pgadapter/issues/4481)) ([5fc4b7c](https://github.com/GoogleCloudPlatform/pgadapter/commit/5fc4b7c82511c58becd91fd899137f0ce3fa0f23))
* update dependency microsoft.net.test.sdk to 18.6.0 ([#4482](https://github.com/GoogleCloudPlatform/pgadapter/issues/4482)) ([a9bb295](https://github.com/GoogleCloudPlatform/pgadapter/commit/a9bb295f0845746010ad8ce270cd08a5ae1c1c13))
* update dependency npgsql to 10.0.3 ([#4462](https://github.com/GoogleCloudPlatform/pgadapter/issues/4462)) ([798880e](https://github.com/GoogleCloudPlatform/pgadapter/commit/798880e5d086dddd9f264a8f415b2bdc4e66088c))
* update dependency nunit to 4.6.1 ([#4483](https://github.com/GoogleCloudPlatform/pgadapter/issues/4483)) ([e126269](https://github.com/GoogleCloudPlatform/pgadapter/commit/e126269ade16c41d6d5c47758542adeea3b4fbd5))
* update dependency nunit.analyzers to 4.14.0 ([#4484](https://github.com/GoogleCloudPlatform/pgadapter/issues/4484)) ([fff7991](https://github.com/GoogleCloudPlatform/pgadapter/commit/fff7991eb6b6008708914f79b67cfe3725cd0bd7))
* update dependency org.hibernate.orm:hibernate-core to v7.4.2.final ([#4526](https://github.com/GoogleCloudPlatform/pgadapter/issues/4526)) ([46d15d9](https://github.com/GoogleCloudPlatform/pgadapter/commit/46d15d989f15a6a8ce509e564031c848fa697c42))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.5.15 ([#4463](https://github.com/GoogleCloudPlatform/pgadapter/issues/4463)) ([5c82e7b](https://github.com/GoogleCloudPlatform/pgadapter/commit/5c82e7b11ffe73eda7751c0a53ec7d433176d9fe))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.15 ([#4465](https://github.com/GoogleCloudPlatform/pgadapter/issues/4465)) ([cec157d](https://github.com/GoogleCloudPlatform/pgadapter/commit/cec157deb587e06a2a5804c212a464386e180095))
* update dependency org.springframework.boot:spring-boot-starter-parent to v4 ([#4078](https://github.com/GoogleCloudPlatform/pgadapter/issues/4078)) ([dda4003](https://github.com/GoogleCloudPlatform/pgadapter/commit/dda4003bc2a74e862405163437a9804d955504f3))
* update dependency org.testcontainers:testcontainers-bom to v2 ([#3881](https://github.com/GoogleCloudPlatform/pgadapter/issues/3881)) ([6b479b7](https://github.com/GoogleCloudPlatform/pgadapter/commit/6b479b7d88a2e5ed7f180cf56c4aa44069bbb99c))
* update dependency prisma to v7 ([#4079](https://github.com/GoogleCloudPlatform/pgadapter/issues/4079)) ([841a199](https://github.com/GoogleCloudPlatform/pgadapter/commit/841a19930647d4a4f167e1379c9379b8ab7bdbb9))
* update dependency psycopg to v3.3.4 ([#4469](https://github.com/GoogleCloudPlatform/pgadapter/issues/4469)) ([58be2a9](https://github.com/GoogleCloudPlatform/pgadapter/commit/58be2a9683a84f9c374e1689dc0b833378da55c6))
* update dependency psycopg-binary to v3.3.4 ([#4471](https://github.com/GoogleCloudPlatform/pgadapter/issues/4471)) ([6db6571](https://github.com/GoogleCloudPlatform/pgadapter/commit/6db657188e6dbfc6583eaebf517d3480b0d3931e))
* update dependency python ([#3019](https://github.com/GoogleCloudPlatform/pgadapter/issues/3019)) ([56c1494](https://github.com/GoogleCloudPlatform/pgadapter/commit/56c1494dd975510e4a56d0e4f5c409b6719b440d))
* update dependency pytz to v2026.2 ([#4486](https://github.com/GoogleCloudPlatform/pgadapter/issues/4486)) ([7988cb7](https://github.com/GoogleCloudPlatform/pgadapter/commit/7988cb7056a8f1716fafb655ae752ea2c7e56008))
* update dependency requests to v2.34.2 ([#4487](https://github.com/GoogleCloudPlatform/pgadapter/issues/4487)) ([bfc6b5e](https://github.com/GoogleCloudPlatform/pgadapter/commit/bfc6b5e672ccae1f6af175e0c8df1e3da5b09ef6))
* update dependency ruby to v4.0.5 ([#4472](https://github.com/GoogleCloudPlatform/pgadapter/issues/4472)) ([51d3cb8](https://github.com/GoogleCloudPlatform/pgadapter/commit/51d3cb88cf06c43ddcd9bfd011f643ab5f165447))
* update dependency sqlalchemy to v2.0.50 ([#4494](https://github.com/GoogleCloudPlatform/pgadapter/issues/4494)) ([a72372a](https://github.com/GoogleCloudPlatform/pgadapter/commit/a72372a0d4b8885be477db28f4f506a573c43ecc))
* update dependency sqlalchemy to v2.0.51 ([#4506](https://github.com/GoogleCloudPlatform/pgadapter/issues/4506)) ([96054ad](https://github.com/GoogleCloudPlatform/pgadapter/commit/96054add6f502ef4ed2b28735cf70c1e8757f670))
* update dependency testcontainers to 4.12.0 ([#4501](https://github.com/GoogleCloudPlatform/pgadapter/issues/4501)) ([c5c1ad3](https://github.com/GoogleCloudPlatform/pgadapter/commit/c5c1ad3a5e07983ac820a77f383e489af1fd8991))
* update dependency testcontainers to v12 ([#4495](https://github.com/GoogleCloudPlatform/pgadapter/issues/4495)) ([f545743](https://github.com/GoogleCloudPlatform/pgadapter/commit/f545743f0e42ee8a01fe2418035638aff5b348a8))
* update dependency typescript to v6 ([#4496](https://github.com/GoogleCloudPlatform/pgadapter/issues/4496)) ([96d6ea2](https://github.com/GoogleCloudPlatform/pgadapter/commit/96d6ea2897f8f9ac711b29cb6c40c0e8abbfbf31))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v572 ([#4498](https://github.com/GoogleCloudPlatform/pgadapter/issues/4498)) ([e1e14d2](https://github.com/GoogleCloudPlatform/pgadapter/commit/e1e14d27f8ecb5fd6993c370554fa7c51576f40a))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v573 ([#4515](https://github.com/GoogleCloudPlatform/pgadapter/issues/4515)) ([2fde63c](https://github.com/GoogleCloudPlatform/pgadapter/commit/2fde63cebd9aeba02d0a1a31d43da4dba61d5c59))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 25e0ca9 ([#4459](https://github.com/GoogleCloudPlatform/pgadapter/issues/4459)) ([9cf4d70](https://github.com/GoogleCloudPlatform/pgadapter/commit/9cf4d70023df0be01103043e475ae8410b55f043))
* update go toolchain directive to v1.26.4 ([#4474](https://github.com/GoogleCloudPlatform/pgadapter/issues/4474)) ([4d51625](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d516254d5aa88f30c8db40b23ec5afaeb2e4098))
* update golang docker tag to v1.26.4 ([#4475](https://github.com/GoogleCloudPlatform/pgadapter/issues/4475)) ([cb63ea5](https://github.com/GoogleCloudPlatform/pgadapter/commit/cb63ea59aaaa27b6ba8bdaaa7cc7371c49917838))
* update maven docker tag to v3.9.16 ([#4476](https://github.com/GoogleCloudPlatform/pgadapter/issues/4476)) ([22de1c8](https://github.com/GoogleCloudPlatform/pgadapter/commit/22de1c893ce2cd2c88f5cc85a814a9cca6cf19ec))
* update module cloud.google.com/go/spanner to v1.92.0 ([#4510](https://github.com/GoogleCloudPlatform/pgadapter/issues/4510)) ([3491408](https://github.com/GoogleCloudPlatform/pgadapter/commit/3491408a45c17d634506468bb3819828b3089051))
* update module github.com/jackc/pgx/v5 to v5.10.0 ([#4489](https://github.com/GoogleCloudPlatform/pgadapter/issues/4489)) ([0a7d6c0](https://github.com/GoogleCloudPlatform/pgadapter/commit/0a7d6c0ce30ca8936ed537992ce1a6fa0938cea7))
* update module github.com/moby/moby/api to v1.54.2 ([#4477](https://github.com/GoogleCloudPlatform/pgadapter/issues/4477)) ([99925e3](https://github.com/GoogleCloudPlatform/pgadapter/commit/99925e30d34efe00ebda9b4c099e2703d74c8346))
* update module github.com/moby/moby/api to v1.55.0 ([#4516](https://github.com/GoogleCloudPlatform/pgadapter/issues/4516)) ([5db91a6](https://github.com/GoogleCloudPlatform/pgadapter/commit/5db91a65b769c088865418221dc6173c63c2bf2a))
* update module github.com/testcontainers/testcontainers-go to v0.43.0 ([#4517](https://github.com/GoogleCloudPlatform/pgadapter/issues/4517)) ([0d88c8f](https://github.com/GoogleCloudPlatform/pgadapter/commit/0d88c8f4d68b145231a6967be96357613d9bbd3e))
* update module google.golang.org/api to v0.284.0 ([#4490](https://github.com/GoogleCloudPlatform/pgadapter/issues/4490)) ([be11111](https://github.com/GoogleCloudPlatform/pgadapter/commit/be11111472b5a20d9b02ab37c37b77e8f1ebd493))
* update module google.golang.org/api to v0.285.0 ([#4511](https://github.com/GoogleCloudPlatform/pgadapter/issues/4511)) ([1cb9a10](https://github.com/GoogleCloudPlatform/pgadapter/commit/1cb9a100c992024bbc3ab1c16b912dd66b7f1d6f))
* update spring-boot.version to v4.1.0 ([#4491](https://github.com/GoogleCloudPlatform/pgadapter/issues/4491)) ([62fcf22](https://github.com/GoogleCloudPlatform/pgadapter/commit/62fcf2233823ab8dd1ca0f3391cead22a92469dc))
* update ubuntu docker tag to v26 ([#4499](https://github.com/GoogleCloudPlatform/pgadapter/issues/4499)) ([83d5738](https://github.com/GoogleCloudPlatform/pgadapter/commit/83d57380422c7273eb2aa4c6530519bf215603f3))

## [0.54.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.54.0...v0.54.1) (2026-04-29)


### Bug Fixes

* emit variant-specific command tag for DEALLOCATE ALL and DISCARD ([#4315](https://github.com/GoogleCloudPlatform/pgadapter/issues/4315)) ([5514ce3](https://github.com/GoogleCloudPlatform/pgadapter/commit/5514ce31e1190450375d67d04222627fdc15362d))


### Performance Improvements

* move cache used for described statements from connection to server ([#4340](https://github.com/GoogleCloudPlatform/pgadapter/issues/4340)) ([46f4734](https://github.com/GoogleCloudPlatform/pgadapter/commit/46f47341063f1f328963233254a48916eac9eadd))
* precalculate and cache data format for a query result ([#4386](https://github.com/GoogleCloudPlatform/pgadapter/issues/4386)) ([9591b14](https://github.com/GoogleCloudPlatform/pgadapter/commit/9591b14277a4c23f40b5471e7ccd6b1ccb48a22c))
* use a static method for binding bool params ([#4356](https://github.com/GoogleCloudPlatform/pgadapter/issues/4356)) ([5cb2e5d](https://github.com/GoogleCloudPlatform/pgadapter/commit/5cb2e5d4e749d33f7689c5043b48a20fe6ae794a))
* use static binders for paramter values ([#4363](https://github.com/GoogleCloudPlatform/pgadapter/issues/4363)) ([5094a55](https://github.com/GoogleCloudPlatform/pgadapter/commit/5094a55d62824e0307e6344116f3f236b75b7676))


### Dependencies

* override plexus version ([#4298](https://github.com/GoogleCloudPlatform/pgadapter/issues/4298)) ([0a7576d](https://github.com/GoogleCloudPlatform/pgadapter/commit/0a7576dbfd32af087938c12a1effdedd6f4ff055))
* update alpine docker tag to v3.23.4 ([#4341](https://github.com/GoogleCloudPlatform/pgadapter/issues/4341)) ([7ce1ca3](https://github.com/GoogleCloudPlatform/pgadapter/commit/7ce1ca300f9c5668c2ea34b56faecaada6e8b3ee))
* update dependency com.fasterxml.jackson.core:jackson-databind to v2.21.3 ([#4394](https://github.com/GoogleCloudPlatform/pgadapter/issues/4394)) ([df9312b](https://github.com/GoogleCloudPlatform/pgadapter/commit/df9312b2c727f48c3c4ce7e7f215ba446de6e776))
* update dependency commons-codec:commons-codec to v1.22.0 ([#4390](https://github.com/GoogleCloudPlatform/pgadapter/issues/4390)) ([8edf8f0](https://github.com/GoogleCloudPlatform/pgadapter/commit/8edf8f07e79adbfe7cfca70386e471532b0aa754))
* update dependency coverlet.collector to 8.0.1 ([#4303](https://github.com/GoogleCloudPlatform/pgadapter/issues/4303)) ([4647701](https://github.com/GoogleCloudPlatform/pgadapter/commit/4647701dbc8884c13e3e42102744faa39c6dca27))
* update dependency django to v5.2.13 [security] ([#4309](https://github.com/GoogleCloudPlatform/pgadapter/issues/4309)) ([113dc44](https://github.com/GoogleCloudPlatform/pgadapter/commit/113dc44403d54261299d2bb08c6dc3cb0b60b0f9))
* update dependency go to v1.26.2 ([#4310](https://github.com/GoogleCloudPlatform/pgadapter/issues/4310)) ([ffd518c](https://github.com/GoogleCloudPlatform/pgadapter/commit/ffd518cd1053b38353e37f5df45dcd1d59c45066))
* update dependency google.auth to v2.49.2 ([#4320](https://github.com/GoogleCloudPlatform/pgadapter/issues/4320)) ([68446c8](https://github.com/GoogleCloudPlatform/pgadapter/commit/68446c859140a818153c0e24133e8385058a10f2))
* update dependency gunicorn to v25.3.0 ([#4338](https://github.com/GoogleCloudPlatform/pgadapter/issues/4338)) ([dd8003f](https://github.com/GoogleCloudPlatform/pgadapter/commit/dd8003f5e4e4ab00f4f73547a9ce121f2ede7a88))
* update dependency io.opentelemetry:opentelemetry-bom to v1.61.0 ([#4339](https://github.com/GoogleCloudPlatform/pgadapter/issues/4339)) ([6741322](https://github.com/GoogleCloudPlatform/pgadapter/commit/6741322fc509948b18345dc629168868fdc6d84c))
* update dependency microsoft.net.test.sdk to 18.4.0 ([#4342](https://github.com/GoogleCloudPlatform/pgadapter/issues/4342)) ([79fade9](https://github.com/GoogleCloudPlatform/pgadapter/commit/79fade995d203523d043349a3dfa937a11dd4caf))
* update dependency microsoft.net.test.sdk to 18.5.1 ([#4397](https://github.com/GoogleCloudPlatform/pgadapter/issues/4397)) ([124cf4c](https://github.com/GoogleCloudPlatform/pgadapter/commit/124cf4c7fa815bbffc251da1ca216d05541c2f55))
* update dependency nunit3testadapter to 6.2.0 ([#4343](https://github.com/GoogleCloudPlatform/pgadapter/issues/4343)) ([d96ba4a](https://github.com/GoogleCloudPlatform/pgadapter/commit/d96ba4a9db3e8d346f46e62294ac979836fa9b9e))
* update dependency org.hibernate.orm:hibernate-core to v7.3.1.final ([#4321](https://github.com/GoogleCloudPlatform/pgadapter/issues/4321)) ([79b30a0](https://github.com/GoogleCloudPlatform/pgadapter/commit/79b30a0635cabdbf5c1da43691b02b2d89dbcff8))
* update dependency org.hibernate.orm:hibernate-core to v7.3.2.final ([#4369](https://github.com/GoogleCloudPlatform/pgadapter/issues/4369)) ([9057821](https://github.com/GoogleCloudPlatform/pgadapter/commit/90578218078503bd16fb0e006b9b35beea175b69))
* update dependency org.jetbrains.kotlin:kotlin-stdlib-jdk8 to v2.3.21 ([#4379](https://github.com/GoogleCloudPlatform/pgadapter/issues/4379)) ([7687b18](https://github.com/GoogleCloudPlatform/pgadapter/commit/7687b188dba359c9047ed17be3366fc9928ff8eb))
* update dependency org.postgresql:postgresql to v42.7.11 ([#4395](https://github.com/GoogleCloudPlatform/pgadapter/issues/4395)) ([aeb8a8c](https://github.com/GoogleCloudPlatform/pgadapter/commit/aeb8a8cf9bf0a70b9b438d372e0bd83dc9ea176c))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.5.13 ([#4313](https://github.com/GoogleCloudPlatform/pgadapter/issues/4313)) ([af33870](https://github.com/GoogleCloudPlatform/pgadapter/commit/af338709fd309b7e01d08a51596ff68194c85483))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.5.14 ([#4384](https://github.com/GoogleCloudPlatform/pgadapter/issues/4384)) ([a3e591b](https://github.com/GoogleCloudPlatform/pgadapter/commit/a3e591bf398db054918de3e54727db637f32b86f))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.13 ([#4314](https://github.com/GoogleCloudPlatform/pgadapter/issues/4314)) ([d8cf730](https://github.com/GoogleCloudPlatform/pgadapter/commit/d8cf7307b95a37cc9d340cbdd7cc1ceb0919c27e))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.14 ([#4385](https://github.com/GoogleCloudPlatform/pgadapter/issues/4385)) ([61a2d48](https://github.com/GoogleCloudPlatform/pgadapter/commit/61a2d4875e11f63ff7f077ff63ffe978b2d48ffd))
* update dependency org.testcontainers:testcontainers to v2.0.4 ([#4326](https://github.com/GoogleCloudPlatform/pgadapter/issues/4326)) ([fa6d30b](https://github.com/GoogleCloudPlatform/pgadapter/commit/fa6d30bfd0bff34eba03252d5f1eb00c0abfa286))
* update dependency org.testcontainers:testcontainers to v2.0.5 ([#4378](https://github.com/GoogleCloudPlatform/pgadapter/issues/4378)) ([d28c3c3](https://github.com/GoogleCloudPlatform/pgadapter/commit/d28c3c3ffe62c38f8e4a602f1e11611bf8bb55bb))
* update dependency phpunit/phpunit to v13 ([#4240](https://github.com/GoogleCloudPlatform/pgadapter/issues/4240)) ([4d23992](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d23992957fbdc1795cf85cd1fc12af733c431a8))
* update dependency requests to v2.33.1 ([#4327](https://github.com/GoogleCloudPlatform/pgadapter/issues/4327)) ([6a4520f](https://github.com/GoogleCloudPlatform/pgadapter/commit/6a4520f87e11f4d9f0a736b38335410148c8810b))
* update dependency ruby to v4.0.2 ([#4328](https://github.com/GoogleCloudPlatform/pgadapter/issues/4328)) ([5fdbafe](https://github.com/GoogleCloudPlatform/pgadapter/commit/5fdbafe7bed2a3d7941d1b898b176616218ad454))
* update dependency ruby to v4.0.3 ([#4380](https://github.com/GoogleCloudPlatform/pgadapter/issues/4380)) ([a77bbc8](https://github.com/GoogleCloudPlatform/pgadapter/commit/a77bbc8178ee0ff2fc22aa20a817a6de3b294ecc))
* update dependency testcontainers to v4.14.2 ([#4329](https://github.com/GoogleCloudPlatform/pgadapter/issues/4329)) ([895778b](https://github.com/GoogleCloudPlatform/pgadapter/commit/895778ba12018ae5aec0ab6f710964045a37cacf))
* update golang docker tag to v1.26.2 ([#4330](https://github.com/GoogleCloudPlatform/pgadapter/issues/4330)) ([b67285e](https://github.com/GoogleCloudPlatform/pgadapter/commit/b67285ec18d4ac6ee28b7b5ff8d320011f717c5c))
* update maven docker tag to v3.9.15 ([#4387](https://github.com/GoogleCloudPlatform/pgadapter/issues/4387)) ([1179555](https://github.com/GoogleCloudPlatform/pgadapter/commit/1179555bcbd710cae4caed8efa809c79c2269f39))
* update module cloud.google.com/go/spanner to v1.90.0 ([#4344](https://github.com/GoogleCloudPlatform/pgadapter/issues/4344)) ([ba74c52](https://github.com/GoogleCloudPlatform/pgadapter/commit/ba74c52839a1f2bf2bf9963b98f2ce90b73b059c))
* update module cloud.google.com/go/spanner to v1.91.0 ([#4392](https://github.com/GoogleCloudPlatform/pgadapter/issues/4392)) ([d04e758](https://github.com/GoogleCloudPlatform/pgadapter/commit/d04e758b9b626bd72cf1d453626aef250df61ced))
* update module github.com/jackc/pgx/v5 to v5.9.0 [security] ([#4348](https://github.com/GoogleCloudPlatform/pgadapter/issues/4348)) ([bd2c1ae](https://github.com/GoogleCloudPlatform/pgadapter/commit/bd2c1aeed1877aeda6bb27bf2f2fe596b71c6a8b))
* update module github.com/jackc/pgx/v5 to v5.9.1 ([#4354](https://github.com/GoogleCloudPlatform/pgadapter/issues/4354)) ([78e6c34](https://github.com/GoogleCloudPlatform/pgadapter/commit/78e6c343f7aefe11bbec0e924245dc107396eb0d))
* update module github.com/moby/moby/api to v1.54.2 ([#4396](https://github.com/GoogleCloudPlatform/pgadapter/issues/4396)) ([453cc7f](https://github.com/GoogleCloudPlatform/pgadapter/commit/453cc7f5598e6075384ab6961758d0fe44f30d16))
* update module github.com/montanaflynn/stats to v0.9.0 ([#4346](https://github.com/GoogleCloudPlatform/pgadapter/issues/4346)) ([12cf2d6](https://github.com/GoogleCloudPlatform/pgadapter/commit/12cf2d632c3d44eb110cb02011a41d5e08244b60))
* update module github.com/testcontainers/testcontainers-go to v0.42.0 ([#4355](https://github.com/GoogleCloudPlatform/pgadapter/issues/4355)) ([4067dc9](https://github.com/GoogleCloudPlatform/pgadapter/commit/4067dc9dc36f818b77ca01444d832cce81d467f3))
* update module google.golang.org/api to v0.276.0 ([#4393](https://github.com/GoogleCloudPlatform/pgadapter/issues/4393)) ([1ca2ac9](https://github.com/GoogleCloudPlatform/pgadapter/commit/1ca2ac98da5593e11b70e5b1e7b49fe1b7b3532d))
* update spring-boot.version to v4.0.5 ([#4331](https://github.com/GoogleCloudPlatform/pgadapter/issues/4331)) ([3e3221b](https://github.com/GoogleCloudPlatform/pgadapter/commit/3e3221be23f2ac1410182857540e404e162bc8de))
* update spring-boot.version to v4.0.6 ([#4388](https://github.com/GoogleCloudPlatform/pgadapter/issues/4388)) ([bf8d407](https://github.com/GoogleCloudPlatform/pgadapter/commit/bf8d4071c3464ad0c6a3af85f6c5adff22e2a5d8))

## [0.54.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.53.3...v0.54.0) (2026-04-02)


### Features

* support Python ADBC driver ([#4279](https://github.com/GoogleCloudPlatform/pgadapter/issues/4279)) ([2f1fd3c](https://github.com/GoogleCloudPlatform/pgadapter/commit/2f1fd3c8d38b3bf6772efbf65e347d6f86eb5064)), closes [#4276](https://github.com/GoogleCloudPlatform/pgadapter/issues/4276)


### Bug Fixes

* support COPY for FLOAT8/FLOAT4 NaN/Infinity ([#4275](https://github.com/GoogleCloudPlatform/pgadapter/issues/4275)) ([7be5ad3](https://github.com/GoogleCloudPlatform/pgadapter/commit/7be5ad39b204c9e1d4885faaa96ca296fa5c3f3b))


### Dependencies

* update dependency requests to v2.33.0 [security] ([#4265](https://github.com/GoogleCloudPlatform/pgadapter/issues/4265)) ([7d9fb36](https://github.com/GoogleCloudPlatform/pgadapter/commit/7d9fb36587be4e4bbb8de6553acb6d1ec46ff54f))

## [0.53.3](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.53.2...v0.53.3) (2026-03-16)


### Bug Fixes

* copy multi-byte characters using text format failed ([#4216](https://github.com/GoogleCloudPlatform/pgadapter/issues/4216)) ([a183089](https://github.com/GoogleCloudPlatform/pgadapter/commit/a183089f58abdaa671c9706da578c6b76c7042da))


### Performance Improvements

* write numbers directly to the stream ([#4229](https://github.com/GoogleCloudPlatform/pgadapter/issues/4229)) ([55387d1](https://github.com/GoogleCloudPlatform/pgadapter/commit/55387d12e09ae5d6026bb6de3e88865d23dca7dc))


### Dependencies

* update dependency go to v1.26.1 ([#4223](https://github.com/GoogleCloudPlatform/pgadapter/issues/4223)) ([fa09f62](https://github.com/GoogleCloudPlatform/pgadapter/commit/fa09f6200cbe791bb1200187e6561af97b585b63))
* update dependency google.auth to v2.49.1 ([#4230](https://github.com/GoogleCloudPlatform/pgadapter/issues/4230)) ([76ecd47](https://github.com/GoogleCloudPlatform/pgadapter/commit/76ecd477e05283fda98bc40c3e3c41b210088d16))
* update dependency io.opentelemetry:opentelemetry-bom to v1.60.1 ([#4231](https://github.com/GoogleCloudPlatform/pgadapter/issues/4231)) ([fa0490e](https://github.com/GoogleCloudPlatform/pgadapter/commit/fa0490e07190714a599cfcb82e30b2ffabd70cd8))
* update dependency npgsql to 10.0.2 ([#4225](https://github.com/GoogleCloudPlatform/pgadapter/issues/4225)) ([dc45b0e](https://github.com/GoogleCloudPlatform/pgadapter/commit/dc45b0e07bdac90f0651cc50b2cfb320297249f2))
* update dependency nunit to 4.5.1 ([#4187](https://github.com/GoogleCloudPlatform/pgadapter/issues/4187)) ([658e351](https://github.com/GoogleCloudPlatform/pgadapter/commit/658e3510c504b86cc91c2b88b3841c2350710514))
* update dependency nunit.analyzers to 4.12.0 ([#4234](https://github.com/GoogleCloudPlatform/pgadapter/issues/4234)) ([141524f](https://github.com/GoogleCloudPlatform/pgadapter/commit/141524f46a8d9395e7adfe33310c606a30f06d09))
* update dependency nunit3testadapter to 6.1.0 ([#4188](https://github.com/GoogleCloudPlatform/pgadapter/issues/4188)) ([27bca72](https://github.com/GoogleCloudPlatform/pgadapter/commit/27bca7259dd9d3b5f5a2be9585a4ab221d065d5f))
* update dependency org.hibernate.orm:hibernate-core to v7.2.7.final ([#4238](https://github.com/GoogleCloudPlatform/pgadapter/issues/4238)) ([38561bc](https://github.com/GoogleCloudPlatform/pgadapter/commit/38561bc3092a5c83d47cc1f5e661f7b92dd75b7f))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.5.11 ([#4178](https://github.com/GoogleCloudPlatform/pgadapter/issues/4178)) ([aac71b9](https://github.com/GoogleCloudPlatform/pgadapter/commit/aac71b94e3f0859afed51d76d32eb8578e77aec2))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.11 ([#4179](https://github.com/GoogleCloudPlatform/pgadapter/issues/4179)) ([c9da5e8](https://github.com/GoogleCloudPlatform/pgadapter/commit/c9da5e84d6906a1106215d57b81aaeae7ee04a65))
* update dependency pytz to v2026 ([#4197](https://github.com/GoogleCloudPlatform/pgadapter/issues/4197)) ([96d3967](https://github.com/GoogleCloudPlatform/pgadapter/commit/96d39670235228a5869c4724ca672f0a3b8f55b0))
* update dependency testcontainers to 4.11.0 ([#4235](https://github.com/GoogleCloudPlatform/pgadapter/issues/4235)) ([56ea4f9](https://github.com/GoogleCloudPlatform/pgadapter/commit/56ea4f929650aa3adbb525d8d7cc063f04ef00f4))
* update golang docker tag to v1.26.1 ([#4226](https://github.com/GoogleCloudPlatform/pgadapter/issues/4226)) ([d48867f](https://github.com/GoogleCloudPlatform/pgadapter/commit/d48867f06891504f931889127803ccb892b23b09))
* update maven docker tag to v3.9.14 ([#4227](https://github.com/GoogleCloudPlatform/pgadapter/issues/4227)) ([258257b](https://github.com/GoogleCloudPlatform/pgadapter/commit/258257bafcd29cb43839a518aa6029b609381871))
* update module github.com/montanaflynn/stats to v0.8.2 ([#4236](https://github.com/GoogleCloudPlatform/pgadapter/issues/4236)) ([d3357c3](https://github.com/GoogleCloudPlatform/pgadapter/commit/d3357c31960c4a8022ac189cdfb85971e9b27a19))
* update module github.com/testcontainers/testcontainers-go to v0.41.0 ([#4237](https://github.com/GoogleCloudPlatform/pgadapter/issues/4237)) ([4e79caf](https://github.com/GoogleCloudPlatform/pgadapter/commit/4e79caf61d4a0f2bac1af99ceabdd691334b2190))
* update module golang.org/x/oauth2 to v0.36.0 ([#4191](https://github.com/GoogleCloudPlatform/pgadapter/issues/4191)) ([0f73cc8](https://github.com/GoogleCloudPlatform/pgadapter/commit/0f73cc8892dfa813b288cdaac54c245603963b60))
* update module google.golang.org/api to v0.271.0 ([#4192](https://github.com/GoogleCloudPlatform/pgadapter/issues/4192)) ([e3a33f6](https://github.com/GoogleCloudPlatform/pgadapter/commit/e3a33f6c6b9b47c61ee317f64e74c2e0274254f8))

## [0.53.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.53.1...v0.53.2) (2026-03-05)


### Dependencies

* update alpine docker tag to v3.23.3 ([#4134](https://github.com/GoogleCloudPlatform/pgadapter/issues/4134)) ([259fd8e](https://github.com/GoogleCloudPlatform/pgadapter/commit/259fd8e7862dc14973ac841a0c0ef4f5cc775d5b))
* update dependency connectorx to v0.4.5 ([#4171](https://github.com/GoogleCloudPlatform/pgadapter/issues/4171)) ([95c57b9](https://github.com/GoogleCloudPlatform/pgadapter/commit/95c57b9ade1a56f0df1237d7d1a0cf8e1a8ae844))
* update dependency coverlet.collector to v8 ([#4193](https://github.com/GoogleCloudPlatform/pgadapter/issues/4193)) ([fa84997](https://github.com/GoogleCloudPlatform/pgadapter/commit/fa84997060bb6d60abb05ec17896a33100b89d59))
* update dependency django to v5.2.11 [security] ([#4129](https://github.com/GoogleCloudPlatform/pgadapter/issues/4129)) ([76d4402](https://github.com/GoogleCloudPlatform/pgadapter/commit/76d4402d1badffb39f22677de2b80293f2f30139))
* update dependency django to v5.2.12 [security] ([#4173](https://github.com/GoogleCloudPlatform/pgadapter/issues/4173)) ([92d54a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/92d54a80a9d0a6fcb88e0b1d6f3f9987e0c75283))
* update dependency flask to v3.1.3 [security] ([#4156](https://github.com/GoogleCloudPlatform/pgadapter/issues/4156)) ([1eb0b89](https://github.com/GoogleCloudPlatform/pgadapter/commit/1eb0b8962e8a05498071b6a582039ab2cb28653d))
* update dependency go to v1.26.0 ([#4183](https://github.com/GoogleCloudPlatform/pgadapter/issues/4183)) ([8de198a](https://github.com/GoogleCloudPlatform/pgadapter/commit/8de198adc515d19072cdcc29f2720fd5a748923d))
* update dependency google.auth to v2.48.0 ([#4184](https://github.com/GoogleCloudPlatform/pgadapter/issues/4184)) ([670d76e](https://github.com/GoogleCloudPlatform/pgadapter/commit/670d76ea09ac1e84d22fefa2643aa26c2714e068))
* update dependency gunicorn to v25 ([#4194](https://github.com/GoogleCloudPlatform/pgadapter/issues/4194)) ([de0cd4b](https://github.com/GoogleCloudPlatform/pgadapter/commit/de0cd4b8dac1c1f759112481715cdc400f86125b))
* update dependency io.opentelemetry:opentelemetry-bom to v1.59.0 ([#4185](https://github.com/GoogleCloudPlatform/pgadapter/issues/4185)) ([f47bc7e](https://github.com/GoogleCloudPlatform/pgadapter/commit/f47bc7e7d8c18e20bb018b4a61a54a70982143ea))
* update dependency microsoft.net.test.sdk to 18.3.0 ([#4186](https://github.com/GoogleCloudPlatform/pgadapter/issues/4186)) ([e29a5eb](https://github.com/GoogleCloudPlatform/pgadapter/commit/e29a5eb3631e957bb69751f93ec42d7a26304e90))
* update dependency org.postgresql:postgresql to v42.7.10 ([#4177](https://github.com/GoogleCloudPlatform/pgadapter/issues/4177)) ([1bd7766](https://github.com/GoogleCloudPlatform/pgadapter/commit/1bd776651ae7b2eec871dbbf097040c96b225c8e))
* update dependency psycopg to v3.3.3 ([#4169](https://github.com/GoogleCloudPlatform/pgadapter/issues/4169)) ([ad31337](https://github.com/GoogleCloudPlatform/pgadapter/commit/ad31337ca0a4a1887d1ca5fe28789fe621065755))
* update dependency psycopg-binary to v3.3.3 ([#4180](https://github.com/GoogleCloudPlatform/pgadapter/issues/4180)) ([166bcf9](https://github.com/GoogleCloudPlatform/pgadapter/commit/166bcf9e1fe395ab0ac51b7c3e3177e2b30db4d8))
* update dependency ruby to v4 ([#4198](https://github.com/GoogleCloudPlatform/pgadapter/issues/4198)) ([ca782f1](https://github.com/GoogleCloudPlatform/pgadapter/commit/ca782f1f8307a32ea5e1ccf495a78d35c912ffce))
* update dependency testcontainers ([#4130](https://github.com/GoogleCloudPlatform/pgadapter/issues/4130)) ([d867d37](https://github.com/GoogleCloudPlatform/pgadapter/commit/d867d3740ed7d7fc1783895e3ab4a818cb144a15))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v559 ([#4201](https://github.com/GoogleCloudPlatform/pgadapter/issues/4201)) ([a7d6e1e](https://github.com/GoogleCloudPlatform/pgadapter/commit/a7d6e1e4e15d6a73b52fa9068eb66db3d1d3edb9))
* update golang docker tag ([#4189](https://github.com/GoogleCloudPlatform/pgadapter/issues/4189)) ([f32474c](https://github.com/GoogleCloudPlatform/pgadapter/commit/f32474cad852a832b3d365ba798fd80b3e343a44))
* update module cloud.google.com/go/spanner to v1.88.0 ([#4190](https://github.com/GoogleCloudPlatform/pgadapter/issues/4190)) ([1bd9027](https://github.com/GoogleCloudPlatform/pgadapter/commit/1bd9027a8b54588fb071f4858186684b04ce7bcf))
* update spring-boot.version to v4 ([#4202](https://github.com/GoogleCloudPlatform/pgadapter/issues/4202)) ([d9be74b](https://github.com/GoogleCloudPlatform/pgadapter/commit/d9be74bd1c69c24753aed992dda54e419184efc2))

## [0.53.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.53.0...v0.53.1) (2026-02-03)


### Performance Improvements

* remove session pool ([#4124](https://github.com/GoogleCloudPlatform/pgadapter/issues/4124)) ([a0a2cf0](https://github.com/GoogleCloudPlatform/pgadapter/commit/a0a2cf044311d1a791365eb9c46159d622c605d1))


### Dependencies

* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 08429cd ([#3982](https://github.com/GoogleCloudPlatform/pgadapter/issues/3982)) ([5678c54](https://github.com/GoogleCloudPlatform/pgadapter/commit/5678c54f362711084ff1e0a83a2aafc2df13b6c0))

## [0.53.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.52.1...v0.53.0) (2026-01-05)


### Features

* replace FOR NO KEY UPDATE with FOR UPDATE ([#4052](https://github.com/GoogleCloudPlatform/pgadapter/issues/4052)) ([8016915](https://github.com/GoogleCloudPlatform/pgadapter/commit/8016915b2134f6d73df25e0bd9b8e7b8706cfbbb))
* support more PostgreSQL error codes ([#4030](https://github.com/GoogleCloudPlatform/pgadapter/issues/4030)) ([6cd6646](https://github.com/GoogleCloudPlatform/pgadapter/commit/6cd66462be5ee367b065ca4f6919c9659353f881))


### Dependencies

* bump Python version for integration tests ([#4080](https://github.com/GoogleCloudPlatform/pgadapter/issues/4080)) ([d7239aa](https://github.com/GoogleCloudPlatform/pgadapter/commit/d7239aa54a969c8ce6b854cbdc3574a856cb4a78))
* update alpine docker tag ([#4056](https://github.com/GoogleCloudPlatform/pgadapter/issues/4056)) ([d720921](https://github.com/GoogleCloudPlatform/pgadapter/commit/d7209217267e577ff64cb12e74442d1c1436dfb0))
* update dependency @types/node to v25 ([#4071](https://github.com/GoogleCloudPlatform/pgadapter/issues/4071)) ([1eb7a8f](https://github.com/GoogleCloudPlatform/pgadapter/commit/1eb7a8f4982ffe14b4a598e12423527af6977031))
* update dependency com.google.cloud.tools:jib-maven-plugin to v3.5.1 ([#4057](https://github.com/GoogleCloudPlatform/pgadapter/issues/4057)) ([74dbb36](https://github.com/GoogleCloudPlatform/pgadapter/commit/74dbb361e37c0cbb9f7cc6b6962e271507ce44be))
* update dependency go to v1.25.5 ([#4035](https://github.com/GoogleCloudPlatform/pgadapter/issues/4035)) ([70fec62](https://github.com/GoogleCloudPlatform/pgadapter/commit/70fec621ed149265d98bceebb73a74548b6b4d62))
* update dependency google.auth to v2.45.0 ([#4058](https://github.com/GoogleCloudPlatform/pgadapter/issues/4058)) ([adb4f3f](https://github.com/GoogleCloudPlatform/pgadapter/commit/adb4f3feb816cb907cfe0646d11eb12a48b634c8))
* update dependency io.opentelemetry:opentelemetry-bom to v1.57.0 ([#4059](https://github.com/GoogleCloudPlatform/pgadapter/issues/4059)) ([7693139](https://github.com/GoogleCloudPlatform/pgadapter/commit/7693139244418d5778f03b52d741c7512fe8b0c3))
* update dependency node to v24 ([#4073](https://github.com/GoogleCloudPlatform/pgadapter/issues/4073)) ([be29352](https://github.com/GoogleCloudPlatform/pgadapter/commit/be2935283532559cd5b43e1fc5d58bfb077356f2))
* update dependency npgsql to v10 ([#4074](https://github.com/GoogleCloudPlatform/pgadapter/issues/4074)) ([4dd01fd](https://github.com/GoogleCloudPlatform/pgadapter/commit/4dd01fd3ce5f56babc90c904467161f75e14bb5e))
* update dependency nunit.analyzers to 4.11.2 ([#4060](https://github.com/GoogleCloudPlatform/pgadapter/issues/4060)) ([fbe76b5](https://github.com/GoogleCloudPlatform/pgadapter/commit/fbe76b5f2590e307df21af7fb226086a8949655e))
* update dependency nunit3testadapter to v6 ([#4075](https://github.com/GoogleCloudPlatform/pgadapter/issues/4075)) ([06e92c4](https://github.com/GoogleCloudPlatform/pgadapter/commit/06e92c42c9ded396b0f379826336139bc2bf8647))
* update dependency org.hibernate.orm:hibernate-core to v7.1.8.final ([#3956](https://github.com/GoogleCloudPlatform/pgadapter/issues/3956)) ([50c0529](https://github.com/GoogleCloudPlatform/pgadapter/commit/50c052960cda4b2f2c1e6f6964b3e7af1683653f))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.5.8 ([#3983](https://github.com/GoogleCloudPlatform/pgadapter/issues/3983)) ([ec86742](https://github.com/GoogleCloudPlatform/pgadapter/commit/ec867429884a18ccce68c5ea25721fb9b98e4066))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.5.9 ([#4037](https://github.com/GoogleCloudPlatform/pgadapter/issues/4037)) ([4a4f5a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/4a4f5a85c60353bb0afe9467c22de595504bb7ef))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.7 ([#3929](https://github.com/GoogleCloudPlatform/pgadapter/issues/3929)) ([a8feb8d](https://github.com/GoogleCloudPlatform/pgadapter/commit/a8feb8d39b924423896caada11a9f72e5112d8ec))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.9 ([#4036](https://github.com/GoogleCloudPlatform/pgadapter/issues/4036)) ([ec3fbc7](https://github.com/GoogleCloudPlatform/pgadapter/commit/ec3fbc7fd6fada8096e0957320a3decec9a1c566))
* update dependency org.testcontainers:testcontainers to v2.0.2 ([#3958](https://github.com/GoogleCloudPlatform/pgadapter/issues/3958)) ([2214bba](https://github.com/GoogleCloudPlatform/pgadapter/commit/2214bba2ec586a99f248195245160a879ce70844))
* update dependency org.testcontainers:testcontainers to v2.0.3 ([#4046](https://github.com/GoogleCloudPlatform/pgadapter/issues/4046)) ([ae058fd](https://github.com/GoogleCloudPlatform/pgadapter/commit/ae058fd73d93e5622df509fc5facc03549c1598d))
* update dependency org.testcontainers:testcontainers-bom to v1.21.4 ([#4047](https://github.com/GoogleCloudPlatform/pgadapter/issues/4047)) ([f1467b8](https://github.com/GoogleCloudPlatform/pgadapter/commit/f1467b8e5a3b5a0494e57629219020fc7b74d4a3))
* update dependency psycopg to v3.2.12 ([#3931](https://github.com/GoogleCloudPlatform/pgadapter/issues/3931)) ([e2eb5ab](https://github.com/GoogleCloudPlatform/pgadapter/commit/e2eb5ab9134c28166ad45f3c02990be03a14c515))
* update dependency psycopg to v3.3.2 ([#4061](https://github.com/GoogleCloudPlatform/pgadapter/issues/4061)) ([15b715e](https://github.com/GoogleCloudPlatform/pgadapter/commit/15b715e9da0e372101f6747a3db49ce5596f729e))
* update dependency psycopg-binary to v3.2.12 ([#3938](https://github.com/GoogleCloudPlatform/pgadapter/issues/3938)) ([f6ae369](https://github.com/GoogleCloudPlatform/pgadapter/commit/f6ae36912372cee24fad3993169db5fc0a96c0db))
* update dependency psycopg-binary to v3.3.2 ([#4063](https://github.com/GoogleCloudPlatform/pgadapter/issues/4063)) ([29874a5](https://github.com/GoogleCloudPlatform/pgadapter/commit/29874a5290c8a7ff0d17ebd94761b69bfa0c45c6))
* update dependency ruby to v3.4.7 ([#3877](https://github.com/GoogleCloudPlatform/pgadapter/issues/3877)) ([2419b47](https://github.com/GoogleCloudPlatform/pgadapter/commit/2419b47705db38505c8c414c8c2ae557a89cd132))
* update dependency ruby to v3.4.8 ([#4048](https://github.com/GoogleCloudPlatform/pgadapter/issues/4048)) ([51752d3](https://github.com/GoogleCloudPlatform/pgadapter/commit/51752d346bae791c4df4a3d64959d85f9d528868))
* update dependency testcontainers ([#3879](https://github.com/GoogleCloudPlatform/pgadapter/issues/3879)) ([374732b](https://github.com/GoogleCloudPlatform/pgadapter/commit/374732bdbed2e440a419301af3a48f7d656dfd6f))
* update golang docker tag to v1.25.4 ([#3939](https://github.com/GoogleCloudPlatform/pgadapter/issues/3939)) ([77164d4](https://github.com/GoogleCloudPlatform/pgadapter/commit/77164d4f12cadf16f47a08cbeccc8706e4a56321))
* update golang docker tag to v1.25.5 ([#4049](https://github.com/GoogleCloudPlatform/pgadapter/issues/4049)) ([2e1f8eb](https://github.com/GoogleCloudPlatform/pgadapter/commit/2e1f8eb647d5b70f183f32a1ad90398960150355))
* update maven docker tag to v3.9.12 ([#4050](https://github.com/GoogleCloudPlatform/pgadapter/issues/4050)) ([1208dd3](https://github.com/GoogleCloudPlatform/pgadapter/commit/1208dd374f0704c6f54a0d0cf08d4e537d2e66bc))
* update module cloud.google.com/go/spanner to v1.86.1 ([#3961](https://github.com/GoogleCloudPlatform/pgadapter/issues/3961)) ([055a202](https://github.com/GoogleCloudPlatform/pgadapter/commit/055a202667f035db35a0d1a2abec8246d372bc08))
* update module cloud.google.com/go/spanner to v1.87.0 ([#4065](https://github.com/GoogleCloudPlatform/pgadapter/issues/4065)) ([24b2e26](https://github.com/GoogleCloudPlatform/pgadapter/commit/24b2e2661f4b2e1aa447c71b51ef9c9ced2793f4))
* update module github.com/docker/docker to v28.5.2+incompatible ([#3962](https://github.com/GoogleCloudPlatform/pgadapter/issues/3962)) ([0655c41](https://github.com/GoogleCloudPlatform/pgadapter/commit/0655c41af8a7c9e0909f23746c834d1f42075e77))
* update module github.com/golang-migrate/migrate/v4 to v4.19.1 ([#4051](https://github.com/GoogleCloudPlatform/pgadapter/issues/4051)) ([30be629](https://github.com/GoogleCloudPlatform/pgadapter/commit/30be629681f6a1ee89bb30ea58eba90693f3f04c))
* update module github.com/jackc/pgx/v5 to v5.8.0 ([#4066](https://github.com/GoogleCloudPlatform/pgadapter/issues/4066)) ([788ea29](https://github.com/GoogleCloudPlatform/pgadapter/commit/788ea292a138375c7363fd78bd7ab9d81400fbb9))
* update module github.com/testcontainers/testcontainers-go to v0.40.0 ([#4067](https://github.com/GoogleCloudPlatform/pgadapter/issues/4067)) ([7262f56](https://github.com/GoogleCloudPlatform/pgadapter/commit/7262f563a8b82660e11a3c6304dc5a6ff411008c))
* update module golang.org/x/oauth2 to v0.34.0 ([#4068](https://github.com/GoogleCloudPlatform/pgadapter/issues/4068)) ([2edcbd7](https://github.com/GoogleCloudPlatform/pgadapter/commit/2edcbd7e114995b888399e9f2fe374bbe783df73))
* update module google.golang.org/api to v0.258.0 ([#4069](https://github.com/GoogleCloudPlatform/pgadapter/issues/4069)) ([f381727](https://github.com/GoogleCloudPlatform/pgadapter/commit/f381727799271782f66a3b0d7b5f4bd3dd025836))
* update spring-boot.version to v3.5.8 ([#3968](https://github.com/GoogleCloudPlatform/pgadapter/issues/3968)) ([eb6f868](https://github.com/GoogleCloudPlatform/pgadapter/commit/eb6f86811b6d221e986cfa60280fb4238b3a06ce))
* update spring-boot.version to v3.5.9 ([#4053](https://github.com/GoogleCloudPlatform/pgadapter/issues/4053)) ([2dd1d2c](https://github.com/GoogleCloudPlatform/pgadapter/commit/2dd1d2c42a28955778c1e56fd608be00ba20c6be))

## [0.52.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.52.0...v0.52.1) (2025-11-12)


### Dependencies

* update dependency com.google.auto.value:auto-value-annotations to v1.11.1 ([#3924](https://github.com/GoogleCloudPlatform/pgadapter/issues/3924)) ([cb53adf](https://github.com/GoogleCloudPlatform/pgadapter/commit/cb53adf222e4f399309928dc9407896e92f222ac))
* update dependency microsoft.net.test.sdk to 18.0.1 ([#3920](https://github.com/GoogleCloudPlatform/pgadapter/issues/3920)) ([ca20db5](https://github.com/GoogleCloudPlatform/pgadapter/commit/ca20db51a2e292849162a51caa08f51ce9059dca))
* update dependency org.postgresql:r2dbc-postgresql to v1.1.1.release ([#3928](https://github.com/GoogleCloudPlatform/pgadapter/issues/3928)) ([5639e06](https://github.com/GoogleCloudPlatform/pgadapter/commit/5639e06764967a63cc73e92c17c5c13e5bc1c967))
* update dependency sqlalchemy to v2.0.44 ([#3882](https://github.com/GoogleCloudPlatform/pgadapter/issues/3882)) ([2aca408](https://github.com/GoogleCloudPlatform/pgadapter/commit/2aca4086d2bf22effedd6ff7698b12147b51386c))


### Documentation

* fix PostgreSQL JDBC driver version reference in README ([#3923](https://github.com/GoogleCloudPlatform/pgadapter/issues/3923)) ([648624f](https://github.com/GoogleCloudPlatform/pgadapter/commit/648624fdc2d52472d17d7a978b8f76b0eaadc675))

## [0.52.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.51.1...v0.52.0) (2025-11-12)


### Features

* support for wire protocol 3.2 ([#3902](https://github.com/GoogleCloudPlatform/pgadapter/issues/3902)) ([bccd4bb](https://github.com/GoogleCloudPlatform/pgadapter/commit/bccd4bb94f046bf6f244f53b7a19c0dcdb7d518b))


### Bug Fixes

* named prepared statement could return cryptic error message ([#3921](https://github.com/GoogleCloudPlatform/pgadapter/issues/3921)) ([598ad2d](https://github.com/GoogleCloudPlatform/pgadapter/commit/598ad2d34c4cf35bfb60c998e1bb3b341bcc8b3e))


### Dependencies

* update dependency com.fasterxml.jackson.core:jackson-databind to v2.20.1 ([#3896](https://github.com/GoogleCloudPlatform/pgadapter/issues/3896)) ([c1d2bc2](https://github.com/GoogleCloudPlatform/pgadapter/commit/c1d2bc24909649f2a125fd3e94ca974371faf458))
* update dependency django to v5.2.8 [security] ([#3906](https://github.com/GoogleCloudPlatform/pgadapter/issues/3906)) ([b73db32](https://github.com/GoogleCloudPlatform/pgadapter/commit/b73db32155ce3aa0f48c8853ed9467d5b58d52cc))
* update dependency go to v1.25.4 ([#3919](https://github.com/GoogleCloudPlatform/pgadapter/issues/3919)) ([b0b241b](https://github.com/GoogleCloudPlatform/pgadapter/commit/b0b241b29fbe561fb39d94fd0778619122e7ecd7))
* update dependency io.opentelemetry:opentelemetry-bom to v1.55.0 ([#3876](https://github.com/GoogleCloudPlatform/pgadapter/issues/3876)) ([cf69e08](https://github.com/GoogleCloudPlatform/pgadapter/commit/cf69e08373191e09e5104c6900f5fb7bff546b35))
* update dependency org.jetbrains.kotlin:kotlin-stdlib-jdk8 to v2.2.21 ([#3887](https://github.com/GoogleCloudPlatform/pgadapter/issues/3887)) ([7a0f53d](https://github.com/GoogleCloudPlatform/pgadapter/commit/7a0f53d232c2b5e29e494164ffec0b79ec483a1a))
* update dependency org.testcontainers:testcontainers to v2 ([#3880](https://github.com/GoogleCloudPlatform/pgadapter/issues/3880)) ([706b8a2](https://github.com/GoogleCloudPlatform/pgadapter/commit/706b8a281afd61ef1f35a003ccf131427e906831))
* update dependency psycopg to v3.2.11 ([#3870](https://github.com/GoogleCloudPlatform/pgadapter/issues/3870)) ([f992f5d](https://github.com/GoogleCloudPlatform/pgadapter/commit/f992f5dd55c4f5cc1cd413d91d8b25919bccabe0))
* update dependency psycopg-binary to v3.2.11 ([#3871](https://github.com/GoogleCloudPlatform/pgadapter/issues/3871)) ([318cb1f](https://github.com/GoogleCloudPlatform/pgadapter/commit/318cb1fa7ff2847cb10153e0b93172326344fc8e))
* update golang docker tag to v1.25.3 ([#3873](https://github.com/GoogleCloudPlatform/pgadapter/issues/3873)) ([f9a89fa](https://github.com/GoogleCloudPlatform/pgadapter/commit/f9a89fae07849bf6059556c20bbd089e3a77d3a9))

## [0.51.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.51.0...v0.51.1) (2025-10-20)


### Dependencies

* update alpine docker tag to v3.22.2 ([#3848](https://github.com/GoogleCloudPlatform/pgadapter/issues/3848)) ([a96c565](https://github.com/GoogleCloudPlatform/pgadapter/commit/a96c565934e54e4c43aadf2be33fbe3798e9de86))
* update dependency go to v1.25.2 ([#3838](https://github.com/GoogleCloudPlatform/pgadapter/issues/3838)) ([6ee92f4](https://github.com/GoogleCloudPlatform/pgadapter/commit/6ee92f4d867a0c6beea18f6ee00d73fb6836c7d7))
* update dependency go to v1.25.3 ([#3868](https://github.com/GoogleCloudPlatform/pgadapter/issues/3868)) ([f5c6fa3](https://github.com/GoogleCloudPlatform/pgadapter/commit/f5c6fa3228c85c3eab726344c34103f51f10d19c))
* update dependency nunit3testadapter to 5.2.0 ([#3834](https://github.com/GoogleCloudPlatform/pgadapter/issues/3834)) ([a1da1d1](https://github.com/GoogleCloudPlatform/pgadapter/commit/a1da1d1b908c48f2c5cdfb4dfed3bbf0eaf6a0e8))
* update dependency org.postgresql:r2dbc-postgresql to v1.1.0.release ([#3837](https://github.com/GoogleCloudPlatform/pgadapter/issues/3837)) ([f0994f1](https://github.com/GoogleCloudPlatform/pgadapter/commit/f0994f191ccae04ca3b3b049e093be5a548f4eea))
* update dependency testcontainers to v4.13.2 ([#3839](https://github.com/GoogleCloudPlatform/pgadapter/issues/3839)) ([f1cb1f3](https://github.com/GoogleCloudPlatform/pgadapter/commit/f1cb1f3157954a3d3628490780ab55216f9b29d6))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to a1da1d1 ([#3827](https://github.com/GoogleCloudPlatform/pgadapter/issues/3827)) ([9e0d8b2](https://github.com/GoogleCloudPlatform/pgadapter/commit/9e0d8b28b1245f8199014570dbd22e35715b67fd))
* update golang docker tag to v1.25.2 ([#3841](https://github.com/GoogleCloudPlatform/pgadapter/issues/3841)) ([210c805](https://github.com/GoogleCloudPlatform/pgadapter/commit/210c805b4d9ef7ad522db3a8ae8648056ac266fb))
* update module github.com/docker/docker to v28.5.1+incompatible ([#3844](https://github.com/GoogleCloudPlatform/pgadapter/issues/3844)) ([e728e12](https://github.com/GoogleCloudPlatform/pgadapter/commit/e728e121eb3a0ebe20f8bf6095138eca0a6476c3))
* update module golang.org/x/oauth2 to v0.32.0 ([#3845](https://github.com/GoogleCloudPlatform/pgadapter/issues/3845)) ([c737ca2](https://github.com/GoogleCloudPlatform/pgadapter/commit/c737ca2203e3d4be0e0a2f3399525ffa7e7e9b4d))
* update module google.golang.org/api to v0.252.0 ([#3842](https://github.com/GoogleCloudPlatform/pgadapter/issues/3842)) ([4570d78](https://github.com/GoogleCloudPlatform/pgadapter/commit/4570d7865c89d9bdaf027db897c34ad639f06fd8))

## [0.51.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.50.3...v0.51.0) (2025-10-06)


### Features

* support transaction timeouts ([#3831](https://github.com/GoogleCloudPlatform/pgadapter/issues/3831)) ([d105d52](https://github.com/GoogleCloudPlatform/pgadapter/commit/d105d52fc6d72bfa2fa5cb3318dea7890a729366))


### Dependencies

* update dependency django to v5.2.7 ([#3815](https://github.com/GoogleCloudPlatform/pgadapter/issues/3815)) ([43771dd](https://github.com/GoogleCloudPlatform/pgadapter/commit/43771dda6a8f672b7589de0440c562db1d5a2b1d))
* update dependency google.auth to v2.41.0 ([#3804](https://github.com/GoogleCloudPlatform/pgadapter/issues/3804)) ([d870682](https://github.com/GoogleCloudPlatform/pgadapter/commit/d870682b0b6b85c0eff6d051ea5ce9647d2a5dc5))
* update dependency google.auth to v2.41.1 ([#3810](https://github.com/GoogleCloudPlatform/pgadapter/issues/3810)) ([e3c734c](https://github.com/GoogleCloudPlatform/pgadapter/commit/e3c734cea145426b8f2c036885fc519b77922b1a))
* update dependency microsoft.net.test.sdk to v18 ([#3821](https://github.com/GoogleCloudPlatform/pgadapter/issues/3821)) ([133a5a4](https://github.com/GoogleCloudPlatform/pgadapter/commit/133a5a442eb20a7278d0e8ff9be899fa5038c4b9))
* update dependency net.java.dev.jna:jna to v5.18.1 ([#3808](https://github.com/GoogleCloudPlatform/pgadapter/issues/3808)) ([df7f5c1](https://github.com/GoogleCloudPlatform/pgadapter/commit/df7f5c16c82096872de6d5549d04b749f857b6df))
* update dependency npgsql to 9.0.4 ([#3830](https://github.com/GoogleCloudPlatform/pgadapter/issues/3830)) ([0fe5ebb](https://github.com/GoogleCloudPlatform/pgadapter/commit/0fe5ebbfca0a06300bbe30989ae2e216563d66da))
* update dependency org.checkerframework:checker-qual to v3.51.1 ([#3820](https://github.com/GoogleCloudPlatform/pgadapter/issues/3820)) ([b443134](https://github.com/GoogleCloudPlatform/pgadapter/commit/b4431342b4a80cb572edc1982c91a7344ec4d38a))
* update dependency org.hibernate.orm:hibernate-core to v7.1.2.final ([#3800](https://github.com/GoogleCloudPlatform/pgadapter/issues/3800)) ([7c8229f](https://github.com/GoogleCloudPlatform/pgadapter/commit/7c8229f8adcf4cb3d9a82fddebd43fadacec35f2))
* update dependency org.hibernate.orm:hibernate-core to v7.1.3.final ([#3828](https://github.com/GoogleCloudPlatform/pgadapter/issues/3828)) ([717ec34](https://github.com/GoogleCloudPlatform/pgadapter/commit/717ec3499ecaefd5a631057db7b6c7e5a1122306))
* update dependency pandas to v2.3.3 ([#3801](https://github.com/GoogleCloudPlatform/pgadapter/issues/3801)) ([1532c25](https://github.com/GoogleCloudPlatform/pgadapter/commit/1532c25072e73190faf478f0fb2504c040e6a9b8))
* update dependency testcontainers to v4.13.1 ([#3792](https://github.com/GoogleCloudPlatform/pgadapter/issues/3792)) ([f35a623](https://github.com/GoogleCloudPlatform/pgadapter/commit/f35a6237bf3f804f565077bb20509d41d27ed4f5))
* update dependency typescript to v5.9.3 ([#3811](https://github.com/GoogleCloudPlatform/pgadapter/issues/3811)) ([697d927](https://github.com/GoogleCloudPlatform/pgadapter/commit/697d92702d778deaa3edcd78b4a90f3d75adc1b6))
* update eclipse-temurin docker tag to v25 ([#3795](https://github.com/GoogleCloudPlatform/pgadapter/issues/3795)) ([22caf6c](https://github.com/GoogleCloudPlatform/pgadapter/commit/22caf6c812aa04aed6d7c208fe807aa20a4d55d4))
* update module cloud.google.com/go/spanner to v1.86.0 ([#3799](https://github.com/GoogleCloudPlatform/pgadapter/issues/3799)) ([66e5a9b](https://github.com/GoogleCloudPlatform/pgadapter/commit/66e5a9b03c223bd86920a075f59bb191b8ba4400))
* update module github.com/docker/docker to v28.5.0+incompatible ([#3823](https://github.com/GoogleCloudPlatform/pgadapter/issues/3823)) ([327767b](https://github.com/GoogleCloudPlatform/pgadapter/commit/327767bf989ba7ebbc6c8c5143141e2e8a497e8a))
* update module google.golang.org/api to v0.250.0 ([#3794](https://github.com/GoogleCloudPlatform/pgadapter/issues/3794)) ([c818469](https://github.com/GoogleCloudPlatform/pgadapter/commit/c8184690dddce7c808f21a1491c1f9f714fcc82a))
* update module google.golang.org/api to v0.251.0 ([#3809](https://github.com/GoogleCloudPlatform/pgadapter/issues/3809)) ([d0dcaee](https://github.com/GoogleCloudPlatform/pgadapter/commit/d0dcaeed989e723729ee3a2d69be39f9fd939b7a))
* update postgres docker tag to v18 ([#3796](https://github.com/GoogleCloudPlatform/pgadapter/issues/3796)) ([a95d7de](https://github.com/GoogleCloudPlatform/pgadapter/commit/a95d7de0976f9173118779af4dbdaa3ab53decf3))

## [0.50.3](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.50.2...v0.50.3) (2025-09-23)


### Dependencies

* update actions/setup-node action to v5 ([#3698](https://github.com/GoogleCloudPlatform/pgadapter/issues/3698)) ([1ec7e0e](https://github.com/GoogleCloudPlatform/pgadapter/commit/1ec7e0e14f6cd5e5955b13586eecc3cef9f90152))
* update actions/setup-python action to v6 ([#3752](https://github.com/GoogleCloudPlatform/pgadapter/issues/3752)) ([93a01c4](https://github.com/GoogleCloudPlatform/pgadapter/commit/93a01c420aaf632cd989b899a00191851f874e50))
* update dependency com.spotify.fmt:fmt-maven-plugin to v2.28 ([#3747](https://github.com/GoogleCloudPlatform/pgadapter/issues/3747)) ([6d4fd48](https://github.com/GoogleCloudPlatform/pgadapter/commit/6d4fd48efedbe552b3c39e9baba3d26e17ff74e2))
* update dependency com.spotify.fmt:fmt-maven-plugin to v2.29 ([#3757](https://github.com/GoogleCloudPlatform/pgadapter/issues/3757)) ([01913db](https://github.com/GoogleCloudPlatform/pgadapter/commit/01913db2b271540d74407b9700a93e77300bd109))
* update dependency io.opentelemetry:opentelemetry-bom to v1.54.0 ([#3717](https://github.com/GoogleCloudPlatform/pgadapter/issues/3717)) ([13fb072](https://github.com/GoogleCloudPlatform/pgadapter/commit/13fb0729bf3127f2b95e4440f925a8afbc96b650))
* update dependency io.opentelemetry:opentelemetry-bom to v1.54.1 ([#3764](https://github.com/GoogleCloudPlatform/pgadapter/issues/3764)) ([f387104](https://github.com/GoogleCloudPlatform/pgadapter/commit/f387104afbcd79c6a5c4efc4d1811367c55f4afb))
* update dependency net.java.dev.jna:jna to v5.18.0 ([#3783](https://github.com/GoogleCloudPlatform/pgadapter/issues/3783)) ([389cea5](https://github.com/GoogleCloudPlatform/pgadapter/commit/389cea5e94703e2a7435d90483b29ff655e0cc0c))
* update dependency org.bouncycastle:bcpkix-jdk18on to v1.82 ([#3754](https://github.com/GoogleCloudPlatform/pgadapter/issues/3754)) ([1a189aa](https://github.com/GoogleCloudPlatform/pgadapter/commit/1a189aaeb8091d375285a41f0268ac7265a12351))
* update dependency org.postgresql:postgresql to v42.7.8 ([#3765](https://github.com/GoogleCloudPlatform/pgadapter/issues/3765)) ([8a9bada](https://github.com/GoogleCloudPlatform/pgadapter/commit/8a9bada1328c92048e29991887dd7d4e48d935d7))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.5.6 ([#3761](https://github.com/GoogleCloudPlatform/pgadapter/issues/3761)) ([61dc042](https://github.com/GoogleCloudPlatform/pgadapter/commit/61dc04285a8b6f3ce8e5714dc17f7a0bb92423ec))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.6 ([#3762](https://github.com/GoogleCloudPlatform/pgadapter/issues/3762)) ([77eab08](https://github.com/GoogleCloudPlatform/pgadapter/commit/77eab08fc713bcaf79aba4e6f2c2f504411fa28c))
* update dependency psycopg to v3.2.10 ([#3742](https://github.com/GoogleCloudPlatform/pgadapter/issues/3742)) ([8a3a25d](https://github.com/GoogleCloudPlatform/pgadapter/commit/8a3a25db7ee73d57d73a113bcee960d043e06ff5))
* update dependency psycopg-binary to v3.2.10 ([#3743](https://github.com/GoogleCloudPlatform/pgadapter/issues/3743)) ([4319033](https://github.com/GoogleCloudPlatform/pgadapter/commit/43190330be73ee604fdf610aba5a376718f5cc6b))
* update dependency testcontainers to v4.13.0 ([#3749](https://github.com/GoogleCloudPlatform/pgadapter/issues/3749)) ([ac7ea38](https://github.com/GoogleCloudPlatform/pgadapter/commit/ac7ea3831b78dc92aa3048117e14df62c4565f6e))
* update module cloud.google.com/go/spanner to v1.85.1 ([#3744](https://github.com/GoogleCloudPlatform/pgadapter/issues/3744)) ([8bdc94b](https://github.com/GoogleCloudPlatform/pgadapter/commit/8bdc94b47a2a87d7c69f969c381a3e957e8d96c0))
* update module github.com/jackc/pgx/v5 to v5.7.6 ([#3745](https://github.com/GoogleCloudPlatform/pgadapter/issues/3745)) ([68935be](https://github.com/GoogleCloudPlatform/pgadapter/commit/68935be6b5315ab457c0ff602c43f943023efe71))
* update module github.com/testcontainers/testcontainers-go to v0.39.0 ([#3766](https://github.com/GoogleCloudPlatform/pgadapter/issues/3766)) ([d180b86](https://github.com/GoogleCloudPlatform/pgadapter/commit/d180b86268cf5bf383c610209a6369c7d0faa085))
* update module github.com/testcontainers/testcontainers-go/modules/postgres to v0.39.0 ([#3767](https://github.com/GoogleCloudPlatform/pgadapter/issues/3767)) ([097774f](https://github.com/GoogleCloudPlatform/pgadapter/commit/097774f05494499a711b2e507ba7315615c40bca))
* update module golang.org/x/oauth2 to v0.31.0 ([#3718](https://github.com/GoogleCloudPlatform/pgadapter/issues/3718)) ([fcde25d](https://github.com/GoogleCloudPlatform/pgadapter/commit/fcde25da629e6942fe922cef3c0e185160b3452f))
* update module google.golang.org/api to v0.249.0 ([#3750](https://github.com/GoogleCloudPlatform/pgadapter/issues/3750)) ([2ab6454](https://github.com/GoogleCloudPlatform/pgadapter/commit/2ab6454b7d3d229a3b978389bc425f06fd08d679))
* update spring-boot.version to v3.5.6 ([#3763](https://github.com/GoogleCloudPlatform/pgadapter/issues/3763)) ([64134a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/64134a86039020223adc66420f50dd59f4eda721))


### Documentation

* create recommended Hikari configuration ([#3781](https://github.com/GoogleCloudPlatform/pgadapter/issues/3781)) ([3ca4a43](https://github.com/GoogleCloudPlatform/pgadapter/commit/3ca4a43c976721b4b30da7e3611bf2141634923f))

## [0.50.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.50.1...v0.50.2) (2025-09-04)


### Bug Fixes

* v0.50.1 docker images are corrupted ([#3702](https://github.com/GoogleCloudPlatform/pgadapter/issues/3702)) ([3018f2d](https://github.com/GoogleCloudPlatform/pgadapter/commit/3018f2d2152c7525535b0f890a1b8a87aa2e485c))

## [0.50.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.50.0...v0.50.1) (2025-09-04)


### Dependencies

* update dependency connectorx to v0.4.4 ([#3651](https://github.com/GoogleCloudPlatform/pgadapter/issues/3651)) ([3d7306c](https://github.com/GoogleCloudPlatform/pgadapter/commit/3d7306cfc593f07d131b69d911d493b5a36c7400))
* update dependency django to v5.2.6 ([#3688](https://github.com/GoogleCloudPlatform/pgadapter/issues/3688)) ([8c76f94](https://github.com/GoogleCloudPlatform/pgadapter/commit/8c76f9492fb0592920350e15523b8fe7fbe4c204))
* update dependency flask to v3.1.2 ([#3653](https://github.com/GoogleCloudPlatform/pgadapter/issues/3653)) ([d50153d](https://github.com/GoogleCloudPlatform/pgadapter/commit/d50153d23cb3f4bc00a9fe1232b91148607b3f30))
* update dependency go to v1.25.0 ([#3641](https://github.com/GoogleCloudPlatform/pgadapter/issues/3641)) ([981a273](https://github.com/GoogleCloudPlatform/pgadapter/commit/981a2731f72b3715cbc997f3eec98ec45c2bfbba))
* update dependency go to v1.25.1 ([#3690](https://github.com/GoogleCloudPlatform/pgadapter/issues/3690)) ([d4f9de3](https://github.com/GoogleCloudPlatform/pgadapter/commit/d4f9de39f01d86d53bd662e62348b2004289f11c))
* update dependency org.checkerframework:checker-qual to v3.50.0 ([#3678](https://github.com/GoogleCloudPlatform/pgadapter/issues/3678)) ([f2e95e9](https://github.com/GoogleCloudPlatform/pgadapter/commit/f2e95e930cbb8b6a44c49c0b24a2efd3166c43dd))
* update dependency org.jetbrains.kotlin:kotlin-stdlib-jdk8 to v2.2.10 ([#3645](https://github.com/GoogleCloudPlatform/pgadapter/issues/3645)) ([dd4ebe6](https://github.com/GoogleCloudPlatform/pgadapter/commit/dd4ebe6a78d930430a06f417975ae0232dbac183))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.5.5 ([#3659](https://github.com/GoogleCloudPlatform/pgadapter/issues/3659)) ([d41e94b](https://github.com/GoogleCloudPlatform/pgadapter/commit/d41e94b213cade8ac1500550a9b4d20f2f81db1e))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.5 ([#3662](https://github.com/GoogleCloudPlatform/pgadapter/issues/3662)) ([bd409df](https://github.com/GoogleCloudPlatform/pgadapter/commit/bd409df903b7425a9c9308815ba68083b03eecbe))
* update dependency pandas to v2.3.2 ([#3663](https://github.com/GoogleCloudPlatform/pgadapter/issues/3663)) ([093b635](https://github.com/GoogleCloudPlatform/pgadapter/commit/093b635934cb84aec2095817eb80208daa923c25))
* update dependency requests to v2.32.5 ([#3650](https://github.com/GoogleCloudPlatform/pgadapter/issues/3650)) ([c7b7dda](https://github.com/GoogleCloudPlatform/pgadapter/commit/c7b7ddaef0825a475c778de9210f6b44b818f1b5))
* update dependency sqlalchemy to v2.0.43 ([#3635](https://github.com/GoogleCloudPlatform/pgadapter/issues/3635)) ([7bb4c2d](https://github.com/GoogleCloudPlatform/pgadapter/commit/7bb4c2d410cea3ea735f310a36f85013bfe51bb5))
* update dependency testcontainers to 4.7.0 ([#3679](https://github.com/GoogleCloudPlatform/pgadapter/issues/3679)) ([725bf46](https://github.com/GoogleCloudPlatform/pgadapter/commit/725bf46b20c29633c16e657981fd48921a923364))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to d50153d ([#3672](https://github.com/GoogleCloudPlatform/pgadapter/issues/3672)) ([f0d1531](https://github.com/GoogleCloudPlatform/pgadapter/commit/f0d153110524646bc3cef79d016e950116f150b6))
* update golang docker tag ([#3644](https://github.com/GoogleCloudPlatform/pgadapter/issues/3644)) ([b4e49fb](https://github.com/GoogleCloudPlatform/pgadapter/commit/b4e49fb99f36fc46f2078d91fb41c1d8fe27e871))
* update golang docker tag to v1.25.1 ([#3691](https://github.com/GoogleCloudPlatform/pgadapter/issues/3691)) ([b524382](https://github.com/GoogleCloudPlatform/pgadapter/commit/b524382794d65254b7e148b46bdc3071d261d249))
* update module cloud.google.com/go/spanner to v1.85.0 ([#3680](https://github.com/GoogleCloudPlatform/pgadapter/issues/3680)) ([891787d](https://github.com/GoogleCloudPlatform/pgadapter/commit/891787d086abf0ff41e25b50874715e9582d739c))
* update module github.com/docker/docker to v28.4.0+incompatible ([#3692](https://github.com/GoogleCloudPlatform/pgadapter/issues/3692)) ([758ab3b](https://github.com/GoogleCloudPlatform/pgadapter/commit/758ab3bf4ad7da8ef466817398396aa5336bc9f5))
* update module github.com/golang-migrate/migrate/v4 to v4.19.0 ([#3681](https://github.com/GoogleCloudPlatform/pgadapter/issues/3681)) ([5822f42](https://github.com/GoogleCloudPlatform/pgadapter/commit/5822f42112eeee32efdc1d58b2e8ba39a16d4ac1))
* update module google.golang.org/api to v0.247.0 ([#3642](https://github.com/GoogleCloudPlatform/pgadapter/issues/3642)) ([d32661c](https://github.com/GoogleCloudPlatform/pgadapter/commit/d32661c2af6272e0302d3136c769d56d2fa38f03))
* update module google.golang.org/api to v0.248.0 ([#3654](https://github.com/GoogleCloudPlatform/pgadapter/issues/3654)) ([cdd50ea](https://github.com/GoogleCloudPlatform/pgadapter/commit/cdd50ea0446cc678669b565362ab70f76de869ad))
* update module gorm.io/gorm to v1.30.2 ([#3674](https://github.com/GoogleCloudPlatform/pgadapter/issues/3674)) ([3b99072](https://github.com/GoogleCloudPlatform/pgadapter/commit/3b99072c94ac4c819a4556a8df69da6381f3a3fc))
* update spring-boot.version to v3.5.5 ([#3675](https://github.com/GoogleCloudPlatform/pgadapter/issues/3675)) ([945cac4](https://github.com/GoogleCloudPlatform/pgadapter/commit/945cac41d3ae39d2b24e6d81bf9bccd7cd680417))

## [0.50.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.49.0...v0.50.0) (2025-08-12)


### Features

* a single multiplexed session is used for all operations ([#3636](https://github.com/GoogleCloudPlatform/pgadapter/issues/3636)) ([3cfe7ca](https://github.com/GoogleCloudPlatform/pgadapter/commit/3cfe7ca6a47cfb50e2e9a05fbd323701a0cc0023))


### Dependencies

* update dependency commons-cli:commons-cli to v1.10.0 ([#3610](https://github.com/GoogleCloudPlatform/pgadapter/issues/3610)) ([d30e446](https://github.com/GoogleCloudPlatform/pgadapter/commit/d30e4468fb0adee23d6a990fa0eab92054bacec4))
* update dependency django to v5.2.5 ([#3618](https://github.com/GoogleCloudPlatform/pgadapter/issues/3618)) ([f8e39d5](https://github.com/GoogleCloudPlatform/pgadapter/commit/f8e39d529eb145ae686a0d9f9f63371ad5696139))
* update dependency go to v1.24.6 ([#3622](https://github.com/GoogleCloudPlatform/pgadapter/issues/3622)) ([272c015](https://github.com/GoogleCloudPlatform/pgadapter/commit/272c0152723febcf3321651d1b37d58ec40aa93f))
* update dependency io.opentelemetry:opentelemetry-bom to v1.52.0 ([#3567](https://github.com/GoogleCloudPlatform/pgadapter/issues/3567)) ([3bdbefc](https://github.com/GoogleCloudPlatform/pgadapter/commit/3bdbefc4b8ecc2ecfa260faed64777a61178c3cd))
* update dependency io.opentelemetry:opentelemetry-bom to v1.53.0 ([#3627](https://github.com/GoogleCloudPlatform/pgadapter/issues/3627)) ([86305aa](https://github.com/GoogleCloudPlatform/pgadapter/commit/86305aaad149d3e6aba5a5d4577e3b71cc52a601))
* update dependency node to v22 ([#3634](https://github.com/GoogleCloudPlatform/pgadapter/issues/3634)) ([a6bb952](https://github.com/GoogleCloudPlatform/pgadapter/commit/a6bb952bd0b1e8f59c298f713f18f5927d951cc8))
* update dependency nunit to 4.4.0 ([#3632](https://github.com/GoogleCloudPlatform/pgadapter/issues/3632)) ([3863e56](https://github.com/GoogleCloudPlatform/pgadapter/commit/3863e564c972020cdaff6db4cc181bc50eb592e4))
* update dependency nunit.analyzers to 4.10.0 ([#3628](https://github.com/GoogleCloudPlatform/pgadapter/issues/3628)) ([4409096](https://github.com/GoogleCloudPlatform/pgadapter/commit/4409096f00a75a3821ccbb5cf6ef8c0c519d6491))
* update dependency nunit3testadapter to 5.1.0 ([#3633](https://github.com/GoogleCloudPlatform/pgadapter/issues/3633)) ([d304477](https://github.com/GoogleCloudPlatform/pgadapter/commit/d304477b4fca85a866f4849bca7bc0a791b5a17a))
* update dependency org.hibernate.orm:hibernate-core to v7.0.9.final ([#3609](https://github.com/GoogleCloudPlatform/pgadapter/issues/3609)) ([a5833a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/a5833a81cccf351722d06b3d2ebe3e0fc91b80e4))
* update dependency sqlalchemy to v2.0.42 ([#3580](https://github.com/GoogleCloudPlatform/pgadapter/issues/3580)) ([d0d0ddd](https://github.com/GoogleCloudPlatform/pgadapter/commit/d0d0dddcb050de748b616c5d66ed8cb7f197114e))
* update dependency typescript to v5.9.2 ([#3604](https://github.com/GoogleCloudPlatform/pgadapter/issues/3604)) ([ae1f039](https://github.com/GoogleCloudPlatform/pgadapter/commit/ae1f0397c50f929bec3cfd4b41609fb9c4166555))
* update golang docker tag to v1.24.6 ([#3623](https://github.com/GoogleCloudPlatform/pgadapter/issues/3623)) ([89e780e](https://github.com/GoogleCloudPlatform/pgadapter/commit/89e780eae9ba295472dae3ffc0e42c8b7ad901e5))
* update module cloud.google.com/go/spanner to v1.84.0 ([#3615](https://github.com/GoogleCloudPlatform/pgadapter/issues/3615)) ([0f0d1f9](https://github.com/GoogleCloudPlatform/pgadapter/commit/0f0d1f9c30d12be6813106f39754932aacdf7e95))
* update module cloud.google.com/go/spanner to v1.84.1 ([#3624](https://github.com/GoogleCloudPlatform/pgadapter/issues/3624)) ([f914484](https://github.com/GoogleCloudPlatform/pgadapter/commit/f9144848646f8f305afdb6f8fc71d8e2062ccc7f))
* update module google.golang.org/api to v0.244.0 ([#3597](https://github.com/GoogleCloudPlatform/pgadapter/issues/3597)) ([7fa96e9](https://github.com/GoogleCloudPlatform/pgadapter/commit/7fa96e9a4a2d57f9c19cb429d88ff60f8fb60e1f))
* update module google.golang.org/api to v0.245.0 ([#3617](https://github.com/GoogleCloudPlatform/pgadapter/issues/3617)) ([3f9e567](https://github.com/GoogleCloudPlatform/pgadapter/commit/3f9e567fd960ca70721ea229367e0833f4894277))
* update module google.golang.org/api to v0.246.0 ([#3621](https://github.com/GoogleCloudPlatform/pgadapter/issues/3621)) ([cd0d884](https://github.com/GoogleCloudPlatform/pgadapter/commit/cd0d8841186f3eed7a705e86098932994af110b4))

## [0.49.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.48.5...v0.49.0) (2025-07-29)


### Features

* add command option for tools ([#3570](https://github.com/GoogleCloudPlatform/pgadapter/issues/3570)) ([69a4967](https://github.com/GoogleCloudPlatform/pgadapter/commit/69a49672f8948c899bdbe2793be2de6f4e4e4c99))


### Bug Fixes

* typo in native image build script ([#3177](https://github.com/GoogleCloudPlatform/pgadapter/issues/3177)) ([c9e6e69](https://github.com/GoogleCloudPlatform/pgadapter/commit/c9e6e69287aac736f7b5455ba0edd70907de1d02))


### Dependencies

* update alpine docker tag to v3.22.1 ([#3561](https://github.com/GoogleCloudPlatform/pgadapter/issues/3561)) ([3eddc06](https://github.com/GoogleCloudPlatform/pgadapter/commit/3eddc06e0332cc268c7b6cb3ac0cc1f3df5d1ed0))
* update dependency com.google.googlejavaformat:google-java-format to v1.28.0 ([#3566](https://github.com/GoogleCloudPlatform/pgadapter/issues/3566)) ([eab421f](https://github.com/GoogleCloudPlatform/pgadapter/commit/eab421f23366c528c5b8d6d0dd5c48ecead7df61))
* update dependency org.hibernate.orm:hibernate-core to v7.0.8.final ([#3572](https://github.com/GoogleCloudPlatform/pgadapter/issues/3572)) ([632544c](https://github.com/GoogleCloudPlatform/pgadapter/commit/632544cd2febcf77b6df7e0e1d42f3b1086bfb14))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.4 ([#3562](https://github.com/GoogleCloudPlatform/pgadapter/issues/3562)) ([e6ab659](https://github.com/GoogleCloudPlatform/pgadapter/commit/e6ab6592a22c1a0a577ee121b207058143dc30e8))
* update dependency testcontainers to v4.12.0 ([#3574](https://github.com/GoogleCloudPlatform/pgadapter/issues/3574)) ([0daba42](https://github.com/GoogleCloudPlatform/pgadapter/commit/0daba428e8797af76f386fffc9c1670f58c64986))
* update maven docker tag to v3.9.11 ([#3563](https://github.com/GoogleCloudPlatform/pgadapter/issues/3563)) ([7f9e4f0](https://github.com/GoogleCloudPlatform/pgadapter/commit/7f9e4f0390b556a310b3cba5e7e25ba370a26604))
* update module github.com/testcontainers/testcontainers-go to v0.38.0 ([#3576](https://github.com/GoogleCloudPlatform/pgadapter/issues/3576)) ([0861218](https://github.com/GoogleCloudPlatform/pgadapter/commit/086121864f312cb7afe5f7ca2be767887cbfd9f6))
* update spring-boot.version to v3.5.4 ([#3564](https://github.com/GoogleCloudPlatform/pgadapter/issues/3564)) ([62eb13d](https://github.com/GoogleCloudPlatform/pgadapter/commit/62eb13d64417c5e92cdef5be7db85511b8cebc63))

## [0.48.5](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.48.4...v0.48.5) (2025-07-25)


### Dependencies

* update dependency django to v5.2.4 ([#3517](https://github.com/GoogleCloudPlatform/pgadapter/issues/3517)) ([f6ac587](https://github.com/GoogleCloudPlatform/pgadapter/commit/f6ac58766b8faf753266fdf495ecaf636274bfbf))
* update dependency go to v1.24.5 ([#3531](https://github.com/GoogleCloudPlatform/pgadapter/issues/3531)) ([1a1afc2](https://github.com/GoogleCloudPlatform/pgadapter/commit/1a1afc29af8d9b3504fa1963536cc900dc2fad75))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.10.3 ([#3521](https://github.com/GoogleCloudPlatform/pgadapter/issues/3521)) ([8630b76](https://github.com/GoogleCloudPlatform/pgadapter/commit/8630b7617acb4c3de394a3a2d668d1746a735d06))
* update dependency io.hypersistence:hypersistence-utils-hibernate-70 to v3.10.3 ([#3522](https://github.com/GoogleCloudPlatform/pgadapter/issues/3522)) ([41a069d](https://github.com/GoogleCloudPlatform/pgadapter/commit/41a069d734e467f113f150c8c4f8fb912e6b3d28))
* update dependency pandas to v2.3.1 ([#3529](https://github.com/GoogleCloudPlatform/pgadapter/issues/3529)) ([ceb89b4](https://github.com/GoogleCloudPlatform/pgadapter/commit/ceb89b40549d2f7d005c3ec7aadeb498b28811cb))
* update golang docker tag to v1.24.5 ([#3535](https://github.com/GoogleCloudPlatform/pgadapter/issues/3535)) ([d8513f1](https://github.com/GoogleCloudPlatform/pgadapter/commit/d8513f11cb50325ad386235523689bfee4556feb))
* update module github.com/docker/docker to v28.3.2+incompatible ([#3518](https://github.com/GoogleCloudPlatform/pgadapter/issues/3518)) ([d21879e](https://github.com/GoogleCloudPlatform/pgadapter/commit/d21879ec69926af63f5bb8099bba212f06dc9ae1))
* update module google.golang.org/api to v0.243.0 ([#3516](https://github.com/GoogleCloudPlatform/pgadapter/issues/3516)) ([ac71226](https://github.com/GoogleCloudPlatform/pgadapter/commit/ac712268a7a7c5372f296d4fbf2f2c488468d4ca))

## [0.48.4](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.48.3...v0.48.4) (2025-07-01)


### Dependencies

* update dependency com.fasterxml.jackson.core:jackson-databind to v2.19.1 ([#3460](https://github.com/GoogleCloudPlatform/pgadapter/issues/3460)) ([f588b47](https://github.com/GoogleCloudPlatform/pgadapter/commit/f588b477a4825cc8cdeea5213e6e4182f5f84382))
* update dependency com.google.cloud.tools:jib-maven-plugin to v3.4.6 ([#3487](https://github.com/GoogleCloudPlatform/pgadapter/issues/3487)) ([eb8e034](https://github.com/GoogleCloudPlatform/pgadapter/commit/eb8e034af4eb7c94006bf4cad8280aa8891d5f9d))
* update dependency dotenv to v17 ([#3500](https://github.com/GoogleCloudPlatform/pgadapter/issues/3500)) ([9521d6b](https://github.com/GoogleCloudPlatform/pgadapter/commit/9521d6b96dbc970053ada32521f39ba7abe06ec8))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.10.1 ([#3461](https://github.com/GoogleCloudPlatform/pgadapter/issues/3461)) ([916a98f](https://github.com/GoogleCloudPlatform/pgadapter/commit/916a98f9ce7dbf236aed906531012c8c92f2881b))
* update dependency nunit.analyzers to 4.9.2 ([#3455](https://github.com/GoogleCloudPlatform/pgadapter/issues/3455)) ([75b103e](https://github.com/GoogleCloudPlatform/pgadapter/commit/75b103e265629f343ae61de4e560cde6655f0c30))
* update dependency org.checkerframework:checker-qual to v3.49.5 ([#3508](https://github.com/GoogleCloudPlatform/pgadapter/issues/3508)) ([479f043](https://github.com/GoogleCloudPlatform/pgadapter/commit/479f0433e4710191ebc955de7fdea3b6e716c45d))
* update dependency org.hibernate.orm:hibernate-core to v7.0.2.final ([#3457](https://github.com/GoogleCloudPlatform/pgadapter/issues/3457)) ([dfde7d8](https://github.com/GoogleCloudPlatform/pgadapter/commit/dfde7d873f307b6990ec24eea49703999647dd39))
* update dependency org.hibernate.orm:hibernate-core to v7.0.3.final ([#3488](https://github.com/GoogleCloudPlatform/pgadapter/issues/3488)) ([579b4c4](https://github.com/GoogleCloudPlatform/pgadapter/commit/579b4c4927443919d92e4936b6e908c8ce70f744))
* update dependency org.hibernate.orm:hibernate-core to v7.0.4.final ([#3503](https://github.com/GoogleCloudPlatform/pgadapter/issues/3503)) ([95e391e](https://github.com/GoogleCloudPlatform/pgadapter/commit/95e391e36256a72d6ee8b70c584e7e78620e15c4))
* update dependency org.postgresql:postgresql to v42.7.7 [security] ([#3449](https://github.com/GoogleCloudPlatform/pgadapter/issues/3449)) ([c8131dc](https://github.com/GoogleCloudPlatform/pgadapter/commit/c8131dc5040cf61f851a4915112ecd2d567fba95))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.5.3 ([#3472](https://github.com/GoogleCloudPlatform/pgadapter/issues/3472)) ([8c95206](https://github.com/GoogleCloudPlatform/pgadapter/commit/8c95206358027f9976b041bf51f3f590f9153d60))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.3 ([#3474](https://github.com/GoogleCloudPlatform/pgadapter/issues/3474)) ([3324126](https://github.com/GoogleCloudPlatform/pgadapter/commit/3324126bb012e75d7ebef93ab0c2c9c7a37c52e0))
* update dependency org.testcontainers:testcontainers to v1.21.2 ([#3476](https://github.com/GoogleCloudPlatform/pgadapter/issues/3476)) ([7db4313](https://github.com/GoogleCloudPlatform/pgadapter/commit/7db4313e8a8573222d0f5f8524c36ff0729e4b8e))
* update dependency org.testcontainers:testcontainers to v1.21.3 ([#3501](https://github.com/GoogleCloudPlatform/pgadapter/issues/3501)) ([2a67c6e](https://github.com/GoogleCloudPlatform/pgadapter/commit/2a67c6e4b414356162cadc718437787c68e1b8bf))
* update dependency org.testcontainers:testcontainers-bom to v1.21.2 ([#3477](https://github.com/GoogleCloudPlatform/pgadapter/issues/3477)) ([531ecc0](https://github.com/GoogleCloudPlatform/pgadapter/commit/531ecc0e7269e54486dd4b36f75a782ededfbd80))
* update dependency org.testcontainers:testcontainers-bom to v1.21.3 ([#3502](https://github.com/GoogleCloudPlatform/pgadapter/issues/3502)) ([9975dfa](https://github.com/GoogleCloudPlatform/pgadapter/commit/9975dfa72d69871156208fcd86908d3dbe2c1c44))
* update dependency testcontainers to 4.6.0 ([#3458](https://github.com/GoogleCloudPlatform/pgadapter/issues/3458)) ([f242a45](https://github.com/GoogleCloudPlatform/pgadapter/commit/f242a45b118af1609964038c88b94702e4bb303e))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 2866575 ([#3482](https://github.com/GoogleCloudPlatform/pgadapter/issues/3482)) ([dcf2458](https://github.com/GoogleCloudPlatform/pgadapter/commit/dcf245885268d45f9b40bbd018b3b17868c42526))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to cd20f04 ([#3445](https://github.com/GoogleCloudPlatform/pgadapter/issues/3445)) ([0ead1c9](https://github.com/GoogleCloudPlatform/pgadapter/commit/0ead1c9b79413839da8ebe91226a13b695f284b7))
* update maven docker tag to v3.9.10 ([#3490](https://github.com/GoogleCloudPlatform/pgadapter/issues/3490)) ([7cbfdac](https://github.com/GoogleCloudPlatform/pgadapter/commit/7cbfdacc8437b19c13b1b7c8bfab8f55b55e1bde))
* update module cloud.google.com/go/spanner to v1.83.0 ([#3499](https://github.com/GoogleCloudPlatform/pgadapter/issues/3499)) ([2461175](https://github.com/GoogleCloudPlatform/pgadapter/commit/24611755464254850d0d587749c467339c9facc0))
* update module github.com/docker/docker to v28.3.0+incompatible ([#3495](https://github.com/GoogleCloudPlatform/pgadapter/issues/3495)) ([10ac814](https://github.com/GoogleCloudPlatform/pgadapter/commit/10ac8146dd80c95c192e68fdd04abaaa0134881f))
* update module google.golang.org/api to v0.238.0 ([#3459](https://github.com/GoogleCloudPlatform/pgadapter/issues/3459)) ([1f95c67](https://github.com/GoogleCloudPlatform/pgadapter/commit/1f95c67e1ebfc20d5babc95abc3f710421fe21f5))
* update module google.golang.org/api to v0.239.0 ([#3496](https://github.com/GoogleCloudPlatform/pgadapter/issues/3496)) ([30f7dc7](https://github.com/GoogleCloudPlatform/pgadapter/commit/30f7dc7411b79adba90a6ce97802cc94ad9ca1de))
* update module gorm.io/datatypes to v1.2.6 ([#3509](https://github.com/GoogleCloudPlatform/pgadapter/issues/3509)) ([9924af3](https://github.com/GoogleCloudPlatform/pgadapter/commit/9924af3ce87bab66142ab736034cd9a4b49db406))
* update spring-boot.version to v3.5.3 ([#3479](https://github.com/GoogleCloudPlatform/pgadapter/issues/3479)) ([b340553](https://github.com/GoogleCloudPlatform/pgadapter/commit/b3405533bbaa707073b792af3ac4e9156d8d158f))

## [0.48.3](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.48.2...v0.48.3) (2025-06-11)


### Bug Fixes

* query cancelled was returned as a generic Interrupted error for DML ([#3429](https://github.com/GoogleCloudPlatform/pgadapter/issues/3429)) ([96dfef8](https://github.com/GoogleCloudPlatform/pgadapter/commit/96dfef84ec5e7c63c82c4dec9b5ac206f0eb4e7a))


### Dependencies

* update dependency @types/node to v24 ([#3431](https://github.com/GoogleCloudPlatform/pgadapter/issues/3431)) ([183aa40](https://github.com/GoogleCloudPlatform/pgadapter/commit/183aa40da0d06aa1c6780f0565096fd021821ff0))
* update dependency django to v5.2.2 ([#3408](https://github.com/GoogleCloudPlatform/pgadapter/issues/3408)) ([d1836ed](https://github.com/GoogleCloudPlatform/pgadapter/commit/d1836ed01eb0450954bcf9133a07d76454946ecb))
* update dependency django to v5.2.3 ([#3434](https://github.com/GoogleCloudPlatform/pgadapter/issues/3434)) ([d703b0e](https://github.com/GoogleCloudPlatform/pgadapter/commit/d703b0ec061030d3b70ecc549a8d306a4f2e9f97))
* update dependency go to v1.24.4 ([#3419](https://github.com/GoogleCloudPlatform/pgadapter/issues/3419)) ([30fa388](https://github.com/GoogleCloudPlatform/pgadapter/commit/30fa388ce0ecf92a8bbee8153c56af8e4e1de2d7))
* update dependency google.auth to v2.40.3 ([#3411](https://github.com/GoogleCloudPlatform/pgadapter/issues/3411)) ([52740f0](https://github.com/GoogleCloudPlatform/pgadapter/commit/52740f0945946603fc8db0c160ba67c913a2cb88))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.10.0 ([#3430](https://github.com/GoogleCloudPlatform/pgadapter/issues/3430)) ([d3104b3](https://github.com/GoogleCloudPlatform/pgadapter/commit/d3104b39c2896131607f08c8216a42b6d42ba99d))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.9.11 ([#3424](https://github.com/GoogleCloudPlatform/pgadapter/issues/3424)) ([ffbe529](https://github.com/GoogleCloudPlatform/pgadapter/commit/ffbe529223e2c0452b9173de12298cea639a5d03))
* update dependency io.opentelemetry:opentelemetry-bom to v1.51.0 ([#3422](https://github.com/GoogleCloudPlatform/pgadapter/issues/3422)) ([d88476a](https://github.com/GoogleCloudPlatform/pgadapter/commit/d88476a888f224db35c9f308ed7ec93ccc9130ce))
* update dependency org.hibernate.orm:hibernate-core to v7.0.1.final ([#3436](https://github.com/GoogleCloudPlatform/pgadapter/issues/3436)) ([7149ee4](https://github.com/GoogleCloudPlatform/pgadapter/commit/7149ee416767cf74f35804e537498348b27cf47f))
* update dependency pandas to v2.3.0 ([#3412](https://github.com/GoogleCloudPlatform/pgadapter/issues/3412)) ([0369af8](https://github.com/GoogleCloudPlatform/pgadapter/commit/0369af861e1296fd98d4c8da5bdbb8ef95437e8f))
* update dependency requests to v2.32.4 ([#3428](https://github.com/GoogleCloudPlatform/pgadapter/issues/3428)) ([7710d61](https://github.com/GoogleCloudPlatform/pgadapter/commit/7710d61c1d9df0c420c673f6a155fda73c99c3fd))
* update dependency testcontainers to 4.5.0 ([#3425](https://github.com/GoogleCloudPlatform/pgadapter/issues/3425)) ([66f337b](https://github.com/GoogleCloudPlatform/pgadapter/commit/66f337baf524886e0122ac73a45c1893b8230aa3))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 094f5b1 ([#3415](https://github.com/GoogleCloudPlatform/pgadapter/issues/3415)) ([0735656](https://github.com/GoogleCloudPlatform/pgadapter/commit/07356568ba5d16385d42e154e22eaad0995f4afc))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 2e3b181 ([#3393](https://github.com/GoogleCloudPlatform/pgadapter/issues/3393)) ([df82e10](https://github.com/GoogleCloudPlatform/pgadapter/commit/df82e10c16cf9ae2d3665408c91e5e5ca6b80d4c))
* update golang docker tag to v1.24.4 ([#3421](https://github.com/GoogleCloudPlatform/pgadapter/issues/3421)) ([50e2321](https://github.com/GoogleCloudPlatform/pgadapter/commit/50e232153ca911bf3262044b7dd69b7440196342))

## [0.48.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.48.1...v0.48.2) (2025-06-04)


### Bug Fixes

* clean up connection handler if connection fails ([#3405](https://github.com/GoogleCloudPlatform/pgadapter/issues/3405)) ([7eae524](https://github.com/GoogleCloudPlatform/pgadapter/commit/7eae5247c6bc09ed40037ef7d3654441af477b16)), closes [#3402](https://github.com/GoogleCloudPlatform/pgadapter/issues/3402)


### Dependencies

* update alpine docker tag ([#3395](https://github.com/GoogleCloudPlatform/pgadapter/issues/3395)) ([92c7712](https://github.com/GoogleCloudPlatform/pgadapter/commit/92c771285704350bc79b258f1ef211286ce84ae8))
* update dependency microsoft.net.test.sdk to 17.14.1 ([#3398](https://github.com/GoogleCloudPlatform/pgadapter/issues/3398)) ([3caf0ce](https://github.com/GoogleCloudPlatform/pgadapter/commit/3caf0ce65a6ed9ba9b629dd6a900ba18df38c338))
* update dependency org.bouncycastle:bcpkix-jdk18on to v1.81 ([#3404](https://github.com/GoogleCloudPlatform/pgadapter/issues/3404)) ([6cbd8c0](https://github.com/GoogleCloudPlatform/pgadapter/commit/6cbd8c0c1ed859dbdcc18ee0bc3c7005ad91fb1b))
* update dependency org.checkerframework:checker-qual to v3.49.4 ([#3396](https://github.com/GoogleCloudPlatform/pgadapter/issues/3396)) ([2324d57](https://github.com/GoogleCloudPlatform/pgadapter/commit/2324d57014d80ddafea5fdef24966c1da43de451))
* update dependency org.postgresql:postgresql to v42.7.6 ([#3371](https://github.com/GoogleCloudPlatform/pgadapter/issues/3371)) ([463cf4f](https://github.com/GoogleCloudPlatform/pgadapter/commit/463cf4f64c99f9b79dc0037feaeb9239b647bef3))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 5da6c2e ([#3276](https://github.com/GoogleCloudPlatform/pgadapter/issues/3276)) ([630efdb](https://github.com/GoogleCloudPlatform/pgadapter/commit/630efdbfb78d5aae26ff7c411a71f6d5a33e9236))
* update module github.com/docker/docker to v28.2.2+incompatible ([#3394](https://github.com/GoogleCloudPlatform/pgadapter/issues/3394)) ([472415c](https://github.com/GoogleCloudPlatform/pgadapter/commit/472415c6fd70ea5f91f44308826a71bc889d4961))
* update module google.golang.org/api to v0.236.0 ([#3401](https://github.com/GoogleCloudPlatform/pgadapter/issues/3401)) ([b4b6f94](https://github.com/GoogleCloudPlatform/pgadapter/commit/b4b6f94155ee16dca5def7221e5f3c94b80b398b))

## [0.48.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.48.0...v0.48.1) (2025-05-30)


### Bug Fixes

* add metadata query replacements for JDBC 42.7.6 ([#3384](https://github.com/GoogleCloudPlatform/pgadapter/issues/3384)) ([dc216a6](https://github.com/GoogleCloudPlatform/pgadapter/commit/dc216a601632ec1f25b4e51cf2c64bbf42bbe79e))


### Dependencies

* update dependency nunit.analyzers to 4.8.1 ([#3387](https://github.com/GoogleCloudPlatform/pgadapter/issues/3387)) ([0d9f606](https://github.com/GoogleCloudPlatform/pgadapter/commit/0d9f60657c7efde6ce474afe15c45f9eb48cd4a9))
* update dependency org.hibernate.orm:hibernate-core to v6.6.16.final ([#3353](https://github.com/GoogleCloudPlatform/pgadapter/issues/3353)) ([be70e5d](https://github.com/GoogleCloudPlatform/pgadapter/commit/be70e5da1156dfeefd29192feac808875ef2ece8))
* update dependency org.hibernate.orm:hibernate-core to v6.6.17.final ([#3373](https://github.com/GoogleCloudPlatform/pgadapter/issues/3373)) ([6d496e4](https://github.com/GoogleCloudPlatform/pgadapter/commit/6d496e42eeaa95d7729f34a9e03bdeebd4170915))
* update dependency org.testcontainers:testcontainers to v1.21.1 ([#3388](https://github.com/GoogleCloudPlatform/pgadapter/issues/3388)) ([84af17e](https://github.com/GoogleCloudPlatform/pgadapter/commit/84af17ebfb1813ad6b083c284e209b9528548a5f))
* update dependency org.testcontainers:testcontainers-bom to v1.21.1 ([#3389](https://github.com/GoogleCloudPlatform/pgadapter/issues/3389)) ([293d5ab](https://github.com/GoogleCloudPlatform/pgadapter/commit/293d5ab2b82e837f5247f835ad8b34c425f156af))
* update dependency pg-copy-streams to v7 ([#3366](https://github.com/GoogleCloudPlatform/pgadapter/issues/3366)) ([fca8250](https://github.com/GoogleCloudPlatform/pgadapter/commit/fca8250f4d164527178320ddd5554ca9bbefbedf))
* update dependency testcontainers to v11 ([#3368](https://github.com/GoogleCloudPlatform/pgadapter/issues/3368)) ([cc85edc](https://github.com/GoogleCloudPlatform/pgadapter/commit/cc85edc302280f1cd9b317a76b2c4938ebde66bd))
* update module github.com/docker/docker to v28.2.1+incompatible ([#3382](https://github.com/GoogleCloudPlatform/pgadapter/issues/3382)) ([c4504ff](https://github.com/GoogleCloudPlatform/pgadapter/commit/c4504ffd783b75be30cb33fa68af42f60317a0d7))
* update module google.golang.org/api to v0.235.0 ([#3383](https://github.com/GoogleCloudPlatform/pgadapter/issues/3383)) ([da7a27c](https://github.com/GoogleCloudPlatform/pgadapter/commit/da7a27cf88038aac63a99da5bc932d6386b378c3))
* update module gorm.io/gorm to v1.30.0 ([#3354](https://github.com/GoogleCloudPlatform/pgadapter/issues/3354)) ([0d05979](https://github.com/GoogleCloudPlatform/pgadapter/commit/0d059798662010f595a934169f747219691ea47c))
* update opentelemetry.exporter.version to v0.35.0 ([#3369](https://github.com/GoogleCloudPlatform/pgadapter/issues/3369)) ([75efa95](https://github.com/GoogleCloudPlatform/pgadapter/commit/75efa95c85f6c96820d674423412016b857ec290))

## [0.48.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.47.1...v0.48.0) (2025-05-23)


### Features

* allow Spanner startup parameters in 'options=...' ([#3275](https://github.com/GoogleCloudPlatform/pgadapter/issues/3275)) ([79bcdd9](https://github.com/GoogleCloudPlatform/pgadapter/commit/79bcdd9bc880f44661a3a066a98070ef8887990c))


### Bug Fixes

* enable OpenTelemetry traces in Spanner ([#3310](https://github.com/GoogleCloudPlatform/pgadapter/issues/3310)) ([a240bfd](https://github.com/GoogleCloudPlatform/pgadapter/commit/a240bfdab266ec6dabf5ed3de9b356a824efeb52))
* fix the metric bucketing issue ([#3277](https://github.com/GoogleCloudPlatform/pgadapter/issues/3277)) ([2145a23](https://github.com/GoogleCloudPlatform/pgadapter/commit/2145a23186b51ef5d93511d9bf1765d86bc2d4de))


### Dependencies

* update dependency @google-cloud/spanner to v8 ([#3293](https://github.com/GoogleCloudPlatform/pgadapter/issues/3293)) ([649a6a0](https://github.com/GoogleCloudPlatform/pgadapter/commit/649a6a0d21e8dfc504eb1b09af573c705a54b8e3))
* update dependency com.google.api:gax-grpc to v2.65.0 ([#3252](https://github.com/GoogleCloudPlatform/pgadapter/issues/3252)) ([3c8ab7f](https://github.com/GoogleCloudPlatform/pgadapter/commit/3c8ab7fa914199d17a2880d992ba1bd4ebc7295b))
* update dependency com.google.googlejavaformat:google-java-format to v1.27.0 ([#3265](https://github.com/GoogleCloudPlatform/pgadapter/issues/3265)) ([2226a8d](https://github.com/GoogleCloudPlatform/pgadapter/commit/2226a8d5ababa89872a8e80d8e2540d3f8c0bbe1))
* update dependency com.spotify.fmt:fmt-maven-plugin to v2.27 ([#3253](https://github.com/GoogleCloudPlatform/pgadapter/issues/3253)) ([30b89fa](https://github.com/GoogleCloudPlatform/pgadapter/commit/30b89fa696bd5ec3d0fcc616cf5b2843ec7fe933))
* update dependency django to v5.2.1 ([#3272](https://github.com/GoogleCloudPlatform/pgadapter/issues/3272)) ([17c1b2f](https://github.com/GoogleCloudPlatform/pgadapter/commit/17c1b2f993a5c9e1b8ad335ed6c40a345acaa324))
* update dependency flask to v3.1.1 [security] ([#3303](https://github.com/GoogleCloudPlatform/pgadapter/issues/3303)) ([7beeeea](https://github.com/GoogleCloudPlatform/pgadapter/commit/7beeeea5c5b34b2f00c6e9201c61f8c3ac851e40))
* update dependency go to v1.24.3 ([#3263](https://github.com/GoogleCloudPlatform/pgadapter/issues/3263)) ([7470b79](https://github.com/GoogleCloudPlatform/pgadapter/commit/7470b79a2f52e16f9b3267551794d5f67bfdd32f))
* update dependency google.auth to v2.40.1 ([#3260](https://github.com/GoogleCloudPlatform/pgadapter/issues/3260)) ([793b151](https://github.com/GoogleCloudPlatform/pgadapter/commit/793b15181270f15678ad38c7111522d4f44146f8))
* update dependency google.auth to v2.40.2 ([#3328](https://github.com/GoogleCloudPlatform/pgadapter/issues/3328)) ([699e1e6](https://github.com/GoogleCloudPlatform/pgadapter/commit/699e1e63f19d7f16ac452919856c04f7bc3b9289))
* update dependency io.opentelemetry:opentelemetry-bom to v1.50.0 ([#3283](https://github.com/GoogleCloudPlatform/pgadapter/issues/3283)) ([d8c2f0f](https://github.com/GoogleCloudPlatform/pgadapter/commit/d8c2f0f7b992a9fff643104804c18da4e6754a1b))
* update dependency microsoft.net.test.sdk to 17.14.0 ([#3320](https://github.com/GoogleCloudPlatform/pgadapter/issues/3320)) ([7d0a9a7](https://github.com/GoogleCloudPlatform/pgadapter/commit/7d0a9a7e6b03fe82b2a38e2b7c637ce6ad2bd350))
* update dependency nunit.analyzers to 4.8.0 ([#3344](https://github.com/GoogleCloudPlatform/pgadapter/issues/3344)) ([5345314](https://github.com/GoogleCloudPlatform/pgadapter/commit/5345314d2d00aa41ed3464f069756dcf66bc9bfa))
* update dependency org.checkerframework:checker-qual to v3.49.3 ([#3251](https://github.com/GoogleCloudPlatform/pgadapter/issues/3251)) ([9523288](https://github.com/GoogleCloudPlatform/pgadapter/commit/95232886df5754ec6acb81487b4a75ce828eddab))
* update dependency org.hibernate.orm:hibernate-core to v6.6.14.final ([#3284](https://github.com/GoogleCloudPlatform/pgadapter/issues/3284)) ([4015444](https://github.com/GoogleCloudPlatform/pgadapter/commit/40154448c58e7772ca0858ca23bb7391870e92e1))
* update dependency org.hibernate.orm:hibernate-core to v6.6.15.final ([#3304](https://github.com/GoogleCloudPlatform/pgadapter/issues/3304)) ([9aba8b2](https://github.com/GoogleCloudPlatform/pgadapter/commit/9aba8b2330592fbe18c6654442f5d34db04bdf8f))
* update dependency org.jetbrains.kotlin:kotlin-stdlib-jdk8 to v2.1.21 ([#3295](https://github.com/GoogleCloudPlatform/pgadapter/issues/3295)) ([02c7a36](https://github.com/GoogleCloudPlatform/pgadapter/commit/02c7a36a66cbad61c32e49492bbea85a63f09637))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.5.0 ([#3332](https://github.com/GoogleCloudPlatform/pgadapter/issues/3332)) ([14dc94b](https://github.com/GoogleCloudPlatform/pgadapter/commit/14dc94bc927a93f57307f8d8c88d7ccc1dcd31c2))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.5.0 ([#3333](https://github.com/GoogleCloudPlatform/pgadapter/issues/3333)) ([b581b69](https://github.com/GoogleCloudPlatform/pgadapter/commit/b581b6930a0df93cc4168404ec6ece5cf5efba1d))
* update dependency psycopg to v3.2.8 ([#3285](https://github.com/GoogleCloudPlatform/pgadapter/issues/3285)) ([5bddfa9](https://github.com/GoogleCloudPlatform/pgadapter/commit/5bddfa93d275bbafb6f82f24a62af6c52c42a3bf))
* update dependency psycopg to v3.2.9 ([#3301](https://github.com/GoogleCloudPlatform/pgadapter/issues/3301)) ([d2ea94b](https://github.com/GoogleCloudPlatform/pgadapter/commit/d2ea94b15bb15ae05a958c8f553f76926f9dcd6e))
* update dependency psycopg-binary to v3.2.8 ([#3292](https://github.com/GoogleCloudPlatform/pgadapter/issues/3292)) ([ff75562](https://github.com/GoogleCloudPlatform/pgadapter/commit/ff75562321d03eb0d26e19018f1255338337dd18))
* update dependency psycopg-binary to v3.2.9 ([#3305](https://github.com/GoogleCloudPlatform/pgadapter/issues/3305)) ([9cbb8a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/9cbb8a86c22a04c1e36e229a7c07bd82c47290fe))
* update dependency sqlalchemy to v2.0.41 ([#3343](https://github.com/GoogleCloudPlatform/pgadapter/issues/3343)) ([11d2e5d](https://github.com/GoogleCloudPlatform/pgadapter/commit/11d2e5d61a7e50771818880e825ba12300d245af))
* update eclipse-temurin docker tag to v24 ([#3093](https://github.com/GoogleCloudPlatform/pgadapter/issues/3093)) ([fda542a](https://github.com/GoogleCloudPlatform/pgadapter/commit/fda542ae40f8fb365317a737e21601de47ed4801))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 25272b0 ([#3243](https://github.com/GoogleCloudPlatform/pgadapter/issues/3243)) ([a379eb3](https://github.com/GoogleCloudPlatform/pgadapter/commit/a379eb35627cc93fd708c83ca585559ca7154f08))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to ce16c7c ([#3245](https://github.com/GoogleCloudPlatform/pgadapter/issues/3245)) ([77837cb](https://github.com/GoogleCloudPlatform/pgadapter/commit/77837cb4dd83b8984d65380dc2f8d86f0131434c))
* update golang docker tag to v1.24.3 ([#3268](https://github.com/GoogleCloudPlatform/pgadapter/issues/3268)) ([6972cc8](https://github.com/GoogleCloudPlatform/pgadapter/commit/6972cc877dfa733f5f06efc56ca802a2ac28cc2f))
* update module cloud.google.com/go/spanner to v1.81.0 ([#3278](https://github.com/GoogleCloudPlatform/pgadapter/issues/3278)) ([0637e85](https://github.com/GoogleCloudPlatform/pgadapter/commit/0637e85ff2d05c44ebe7fc54aa781033c8f70051))
* update module cloud.google.com/go/spanner to v1.81.1 ([#3312](https://github.com/GoogleCloudPlatform/pgadapter/issues/3312)) ([7cf713d](https://github.com/GoogleCloudPlatform/pgadapter/commit/7cf713dd07948852475c84dfb7d31c55e459b2ee))
* update module cloud.google.com/go/spanner to v1.82.0 ([#3326](https://github.com/GoogleCloudPlatform/pgadapter/issues/3326)) ([fed30d0](https://github.com/GoogleCloudPlatform/pgadapter/commit/fed30d023e02841216f5fade049bb0bfdd076e74))
* update module github.com/jackc/pgx/v5 to v5.7.5 ([#3314](https://github.com/GoogleCloudPlatform/pgadapter/issues/3314)) ([762d475](https://github.com/GoogleCloudPlatform/pgadapter/commit/762d47536fa21756cac5bb8a5e9176a72dcbeb12))
* update module golang.org/x/oauth2 to v0.30.0 ([#3254](https://github.com/GoogleCloudPlatform/pgadapter/issues/3254)) ([e0c10e9](https://github.com/GoogleCloudPlatform/pgadapter/commit/e0c10e9da9379489d9f71428a6b0ceba0ad8d65f))
* update module google.golang.org/api to v0.232.0 ([#3273](https://github.com/GoogleCloudPlatform/pgadapter/issues/3273)) ([b5ed002](https://github.com/GoogleCloudPlatform/pgadapter/commit/b5ed0029f202860905eb067cc88472ab7ed12e85))
* update module google.golang.org/api to v0.233.0 ([#3327](https://github.com/GoogleCloudPlatform/pgadapter/issues/3327)) ([9bc0b1a](https://github.com/GoogleCloudPlatform/pgadapter/commit/9bc0b1a031a1e37fdecad8457060fa15c757e850))
* update module google.golang.org/api to v0.234.0 ([#3330](https://github.com/GoogleCloudPlatform/pgadapter/issues/3330)) ([3f4d8dc](https://github.com/GoogleCloudPlatform/pgadapter/commit/3f4d8dc14776f856c804ed200bc907cc10cbc0ff))
* update module gorm.io/gorm to v1.26.1 ([#3269](https://github.com/GoogleCloudPlatform/pgadapter/issues/3269)) ([ce16c7c](https://github.com/GoogleCloudPlatform/pgadapter/commit/ce16c7c2aad9d32a013d581754e8126396c722f6))
* update spring-boot.version ([#3335](https://github.com/GoogleCloudPlatform/pgadapter/issues/3335)) ([d7e57ee](https://github.com/GoogleCloudPlatform/pgadapter/commit/d7e57eecbb3df74f7d386fbeeaa9eda71d42d354))
* use libraries-bom for dependency management ([#3294](https://github.com/GoogleCloudPlatform/pgadapter/issues/3294)) ([252e48b](https://github.com/GoogleCloudPlatform/pgadapter/commit/252e48b089eec2e57e35753baa9870572b725017))

## [0.47.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.47.0...v0.47.1) (2025-05-01)


### Bug Fixes

* encoded string too long could be returned ([#3238](https://github.com/GoogleCloudPlatform/pgadapter/issues/3238)) ([12ff70c](https://github.com/GoogleCloudPlatform/pgadapter/commit/12ff70c99c39651f9302945ab4051c2e373c6d58)), closes [#3235](https://github.com/GoogleCloudPlatform/pgadapter/issues/3235)
* send error for invalid startup message ([#3240](https://github.com/GoogleCloudPlatform/pgadapter/issues/3240)) ([71a49a3](https://github.com/GoogleCloudPlatform/pgadapter/commit/71a49a3d25e5565fffe2a75cccf5045beecea4d9)), closes [#3237](https://github.com/GoogleCloudPlatform/pgadapter/issues/3237)
* send UUID values as untyped strings to Spanner ([#3236](https://github.com/GoogleCloudPlatform/pgadapter/issues/3236)) ([00cf1f2](https://github.com/GoogleCloudPlatform/pgadapter/commit/00cf1f211a189bfafc0a3794042d8124088d9d5d))


### Dependencies

* update dependency psycopg to v3.2.7 ([#3228](https://github.com/GoogleCloudPlatform/pgadapter/issues/3228)) ([a076b35](https://github.com/GoogleCloudPlatform/pgadapter/commit/a076b358bf656b34c2955066f45d9380c3bb7555))
* update dependency psycopg-binary to v3.2.7 ([#3229](https://github.com/GoogleCloudPlatform/pgadapter/issues/3229)) ([e72c53c](https://github.com/GoogleCloudPlatform/pgadapter/commit/e72c53cf1c4f507690f254136cb564377135ec6c))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 681c208 ([#3225](https://github.com/GoogleCloudPlatform/pgadapter/issues/3225)) ([25272b0](https://github.com/GoogleCloudPlatform/pgadapter/commit/25272b0701011aa3ed14d7080772e3953c1d80bc))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to bdcc1fb ([#3193](https://github.com/GoogleCloudPlatform/pgadapter/issues/3193)) ([d31eab4](https://github.com/GoogleCloudPlatform/pgadapter/commit/d31eab4f20cf21b9f887633e4328629a9506c78c))

## [0.47.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.46.2...v0.47.0) (2025-04-30)


### Features

* data type uuid supported ([#3223](https://github.com/GoogleCloudPlatform/pgadapter/issues/3223)) ([bdcc1fb](https://github.com/GoogleCloudPlatform/pgadapter/commit/bdcc1fb900473d62a553116bb46a62aa6c622a39))
* support INTERVAL data type ([#2845](https://github.com/GoogleCloudPlatform/pgadapter/issues/2845)) ([90bce2b](https://github.com/GoogleCloudPlatform/pgadapter/commit/90bce2bd9bd68f0d118d2cd405d275aec007e39f))
* support SELECT CURRENT_SCHEMA() AS SCHEMA ([#3187](https://github.com/GoogleCloudPlatform/pgadapter/issues/3187)) ([ba8a26d](https://github.com/GoogleCloudPlatform/pgadapter/commit/ba8a26df6c11836bd1412bed146008b6f31a014b)), closes [#3165](https://github.com/GoogleCloudPlatform/pgadapter/issues/3165)
* switched from lock-scanned ranges to FOR UPDATE ([#3215](https://github.com/GoogleCloudPlatform/pgadapter/issues/3215)) ([f49497c](https://github.com/GoogleCloudPlatform/pgadapter/commit/f49497c80eaf7da6ee32b05408cff1b6ca04fe71))
* update the metric buckets to a fine-grained strategy ([#3154](https://github.com/GoogleCloudPlatform/pgadapter/issues/3154)) ([09fd298](https://github.com/GoogleCloudPlatform/pgadapter/commit/09fd2984dce3c92827139138a7d71b1f4561d932))


### Bug Fixes

* ignore TCP-aliveness check connections ([#3157](https://github.com/GoogleCloudPlatform/pgadapter/issues/3157)) ([21bd422](https://github.com/GoogleCloudPlatform/pgadapter/commit/21bd422832edcb784214a9bde0cb603db4345462))


### Performance Improvements

* cache frequently used session state variables ([#3099](https://github.com/GoogleCloudPlatform/pgadapter/issues/3099)) ([7a073a4](https://github.com/GoogleCloudPlatform/pgadapter/commit/7a073a4044ec6889ac9102be430d0b2135fc7e8b))
* get base64 value for BYTES columns directly from protobuf value ([#3112](https://github.com/GoogleCloudPlatform/pgadapter/issues/3112)) ([b6a71b7](https://github.com/GoogleCloudPlatform/pgadapter/commit/b6a71b701b92c92f5b977be8195d32077453fa00))
* get date values directly from protobuf value ([#3098](https://github.com/GoogleCloudPlatform/pgadapter/issues/3098)) ([b3d4c81](https://github.com/GoogleCloudPlatform/pgadapter/commit/b3d4c814bd898f33a22748a96f0059ddffcf0004))
* get int8 values directly from the protobuf value ([#3097](https://github.com/GoogleCloudPlatform/pgadapter/issues/3097)) ([3129756](https://github.com/GoogleCloudPlatform/pgadapter/commit/3129756de4180c8a01ad14157742d1f42493db4f))
* get jsonb string directly from protobuf value ([#3111](https://github.com/GoogleCloudPlatform/pgadapter/issues/3111)) ([d26091d](https://github.com/GoogleCloudPlatform/pgadapter/commit/d26091dd5139d931a0ba1501bfac524020c8ca5f))
* get string value from protobuf ([#3096](https://github.com/GoogleCloudPlatform/pgadapter/issues/3096)) ([51b8353](https://github.com/GoogleCloudPlatform/pgadapter/commit/51b835363e32039e2e21e504d1269c2bbf1b5f1e))
* minor optimizations for BindMessage ([#3113](https://github.com/GoogleCloudPlatform/pgadapter/issues/3113)) ([3c4394e](https://github.com/GoogleCloudPlatform/pgadapter/commit/3c4394e47699d75f17268f08b9c58871db121c5a))
* send responses directly without creating object ([#3102](https://github.com/GoogleCloudPlatform/pgadapter/issues/3102)) ([0e5d74b](https://github.com/GoogleCloudPlatform/pgadapter/commit/0e5d74bf6d7127865f727bb1b15efa65e5c8823a))
* use a stream mark to read null-terminated string ([#3103](https://github.com/GoogleCloudPlatform/pgadapter/issues/3103)) ([bf2331e](https://github.com/GoogleCloudPlatform/pgadapter/commit/bf2331ef0ac9c5594b892c4d659a6f6aefc2ab4a))
* use array of primitive short for format codes ([#3100](https://github.com/GoogleCloudPlatform/pgadapter/issues/3100)) ([a6eafc8](https://github.com/GoogleCloudPlatform/pgadapter/commit/a6eafc8b77d9b0e0ced97bf6ae25c1595820c418))


### Dependencies

* bump Go test version to 1.23.0 ([#3188](https://github.com/GoogleCloudPlatform/pgadapter/issues/3188)) ([7ac7cfa](https://github.com/GoogleCloudPlatform/pgadapter/commit/7ac7cfaf8c9a1f37ad6936bee8d4ba1cf7dd9f05))
* bump Spanner client library to 6.90.0 ([#3126](https://github.com/GoogleCloudPlatform/pgadapter/issues/3126)) ([eb13263](https://github.com/GoogleCloudPlatform/pgadapter/commit/eb132634d0fc8eba753f7a9b16f76ae4ee856864))
* update dependency @types/node to v22 ([#3084](https://github.com/GoogleCloudPlatform/pgadapter/issues/3084)) ([c34d047](https://github.com/GoogleCloudPlatform/pgadapter/commit/c34d047af7c0b1f0ec0672f0f3a9feba28145ece))
* update dependency com.fasterxml.jackson.core:jackson-databind to v2.19.0 ([#3206](https://github.com/GoogleCloudPlatform/pgadapter/issues/3206)) ([5ccb19b](https://github.com/GoogleCloudPlatform/pgadapter/commit/5ccb19b14e28fe2f9ecb48af4621073a1d208fdd))
* update dependency com.google.googlejavaformat:google-java-format to v1.26.0 ([#3114](https://github.com/GoogleCloudPlatform/pgadapter/issues/3114)) ([523c906](https://github.com/GoogleCloudPlatform/pgadapter/commit/523c906767267913112f259d4c2372238df45088))
* update dependency connectorx to v0.4.3 ([#3161](https://github.com/GoogleCloudPlatform/pgadapter/issues/3161)) ([7de854b](https://github.com/GoogleCloudPlatform/pgadapter/commit/7de854b4b7b903d49c89b8c445eab26e0e74cbb6))
* update dependency django to v5.1.8 [security] ([#3137](https://github.com/GoogleCloudPlatform/pgadapter/issues/3137)) ([c8e913e](https://github.com/GoogleCloudPlatform/pgadapter/commit/c8e913e5ec830c9b8acfa52a8ee0afb71ff992fa))
* update dependency django to v5.2 ([#3140](https://github.com/GoogleCloudPlatform/pgadapter/issues/3140)) ([17b7885](https://github.com/GoogleCloudPlatform/pgadapter/commit/17b788501c816c932c282cbfa8c22f4201bfd07f))
* update dependency go to v1.24.2 ([#3128](https://github.com/GoogleCloudPlatform/pgadapter/issues/3128)) ([078a2a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/078a2a8daa9c31fddd8f61f5dfcbdf52e30734f8))
* update dependency google.auth to v2.39.0 ([#3174](https://github.com/GoogleCloudPlatform/pgadapter/issues/3174)) ([7e6f324](https://github.com/GoogleCloudPlatform/pgadapter/commit/7e6f3242ecb377c3ee7044edf53bbbf341c8aecb))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.9.10 ([#3214](https://github.com/GoogleCloudPlatform/pgadapter/issues/3214)) ([4077191](https://github.com/GoogleCloudPlatform/pgadapter/commit/4077191909e58291a9343cb92dc911c41ead18b0))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.9.8 ([#3117](https://github.com/GoogleCloudPlatform/pgadapter/issues/3117)) ([b87c4b9](https://github.com/GoogleCloudPlatform/pgadapter/commit/b87c4b94572acf16d2d64042abc902f78e991b95))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.9.9 ([#3122](https://github.com/GoogleCloudPlatform/pgadapter/issues/3122)) ([7989128](https://github.com/GoogleCloudPlatform/pgadapter/commit/7989128bc114ac99b5cbcfd0bf4fc1cae9393ebc))
* update dependency io.opentelemetry:opentelemetry-bom to v1.49.0 ([#3143](https://github.com/GoogleCloudPlatform/pgadapter/issues/3143)) ([da3e8f9](https://github.com/GoogleCloudPlatform/pgadapter/commit/da3e8f9b75275bff217bf9c9f4971e00bfef236e))
* update dependency nunit.analyzers to 4.7.0 ([#3132](https://github.com/GoogleCloudPlatform/pgadapter/issues/3132)) ([2fe3b99](https://github.com/GoogleCloudPlatform/pgadapter/commit/2fe3b990224b3e5b1db6c10060a39011646ca65b))
* update dependency org.apache.commons:commons-text to v1.13.1 ([#3163](https://github.com/GoogleCloudPlatform/pgadapter/issues/3163)) ([aef404f](https://github.com/GoogleCloudPlatform/pgadapter/commit/aef404f6eb69b7a1e0c70d640327c9b60236f99a))
* update dependency org.hibernate.orm:hibernate-core to v6.6.12.final ([#3120](https://github.com/GoogleCloudPlatform/pgadapter/issues/3120)) ([f9b77ab](https://github.com/GoogleCloudPlatform/pgadapter/commit/f9b77aba4ff7e8ce169d959410c6add3ffc24b71))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.4.5 ([#3200](https://github.com/GoogleCloudPlatform/pgadapter/issues/3200)) ([aacf7d9](https://github.com/GoogleCloudPlatform/pgadapter/commit/aacf7d9e2243eca94d545c306cf7a55d43b4752d))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.4.5 ([#3201](https://github.com/GoogleCloudPlatform/pgadapter/issues/3201)) ([7a49ef6](https://github.com/GoogleCloudPlatform/pgadapter/commit/7a49ef618ab2cc118db983c4198506fe67a072cb))
* update dependency org.testcontainers:testcontainers to v1.21.0 ([#3196](https://github.com/GoogleCloudPlatform/pgadapter/issues/3196)) ([9382c2d](https://github.com/GoogleCloudPlatform/pgadapter/commit/9382c2df828cd70d75b4684f6956ee8d1f2cb4de))
* update dependency org.testcontainers:testcontainers-bom to v1.21.0 ([#3197](https://github.com/GoogleCloudPlatform/pgadapter/issues/3197)) ([3b0c375](https://github.com/GoogleCloudPlatform/pgadapter/commit/3b0c37592c28f923387ad1c19026e1ce50e68c03))
* update dependency pytz to v2025.2 ([#3087](https://github.com/GoogleCloudPlatform/pgadapter/issues/3087)) ([88a120e](https://github.com/GoogleCloudPlatform/pgadapter/commit/88a120ee953e0df362bc6a87cef46321e5c5ef60))
* update dependency sqlalchemy to v2.0.40 ([#3115](https://github.com/GoogleCloudPlatform/pgadapter/issues/3115)) ([70645cc](https://github.com/GoogleCloudPlatform/pgadapter/commit/70645cc0d36ef67f2563fe24777ada667c1aceee))
* update dependency testcontainers to 4.4.0 ([#3171](https://github.com/GoogleCloudPlatform/pgadapter/issues/3171)) ([ccb9e28](https://github.com/GoogleCloudPlatform/pgadapter/commit/ccb9e28f0444588e5513037b5c3267bc097cd422))
* update dependency testcontainers to v4.10.0 ([#3138](https://github.com/GoogleCloudPlatform/pgadapter/issues/3138)) ([747818b](https://github.com/GoogleCloudPlatform/pgadapter/commit/747818b8ccde15cb0dbcc47208f80f7af1ad48d2))
* update dependency typescript to v5.8.3 ([#3142](https://github.com/GoogleCloudPlatform/pgadapter/issues/3142)) ([499f8cb](https://github.com/GoogleCloudPlatform/pgadapter/commit/499f8cb35716dc4f430768ade78222aad782c404))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 37f29d3 ([#3080](https://github.com/GoogleCloudPlatform/pgadapter/issues/3080)) ([6cf764c](https://github.com/GoogleCloudPlatform/pgadapter/commit/6cf764cd2e5d667a1473f645e9f45a071b42ef30))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 995984e ([#3184](https://github.com/GoogleCloudPlatform/pgadapter/issues/3184)) ([0c9c5ea](https://github.com/GoogleCloudPlatform/pgadapter/commit/0c9c5eac4d340b09ad79c51c0cfff5979afc7d4f))
* update golang docker tag to v1.24.2 ([#3131](https://github.com/GoogleCloudPlatform/pgadapter/issues/3131)) ([367d036](https://github.com/GoogleCloudPlatform/pgadapter/commit/367d0368a8622ecd43a7400345e277bcdf86a718))
* update module cloud.google.com/go/spanner to v1.78.0 ([#3091](https://github.com/GoogleCloudPlatform/pgadapter/issues/3091)) ([12607b9](https://github.com/GoogleCloudPlatform/pgadapter/commit/12607b98442eb60780764849a45dc36061b8fdc7))
* update module cloud.google.com/go/spanner to v1.79.0 ([#3153](https://github.com/GoogleCloudPlatform/pgadapter/issues/3153)) ([3c204f9](https://github.com/GoogleCloudPlatform/pgadapter/commit/3c204f92de7c09d48edf7065745a066d11172f14))
* update module cloud.google.com/go/spanner to v1.80.0 ([#3205](https://github.com/GoogleCloudPlatform/pgadapter/issues/3205)) ([e4b879a](https://github.com/GoogleCloudPlatform/pgadapter/commit/e4b879a3886cef4f086b97a114a0ac8c578bb738))
* update module github.com/docker/docker to v28.0.4+incompatible ([#3088](https://github.com/GoogleCloudPlatform/pgadapter/issues/3088)) ([cb7907f](https://github.com/GoogleCloudPlatform/pgadapter/commit/cb7907fe498fe0772b72cd2a90384ad56d9812b0))
* update module github.com/docker/docker to v28.1.1+incompatible ([#3185](https://github.com/GoogleCloudPlatform/pgadapter/issues/3185)) ([e9baea3](https://github.com/GoogleCloudPlatform/pgadapter/commit/e9baea3ee788ce0acd24e199a98839307c9665b4))
* update module github.com/golang-migrate/migrate/v4 to v4.18.3 ([#3198](https://github.com/GoogleCloudPlatform/pgadapter/issues/3198)) ([a173a06](https://github.com/GoogleCloudPlatform/pgadapter/commit/a173a0699e899a981973ab3bf966b0e532dda2dd))
* update module github.com/jackc/pgx/v5 to v5.7.4 ([#3086](https://github.com/GoogleCloudPlatform/pgadapter/issues/3086)) ([96e8bf0](https://github.com/GoogleCloudPlatform/pgadapter/commit/96e8bf0a7f6d139537837210cb14f3e358213da3))
* update module github.com/testcontainers/testcontainers-go to v0.36.0 ([#3109](https://github.com/GoogleCloudPlatform/pgadapter/issues/3109)) ([1fa81c6](https://github.com/GoogleCloudPlatform/pgadapter/commit/1fa81c6406b8e77e46fbc8ebd67daccc87b7cd8e))
* update module github.com/testcontainers/testcontainers-go to v0.37.0 ([#3207](https://github.com/GoogleCloudPlatform/pgadapter/issues/3207)) ([84f8bb5](https://github.com/GoogleCloudPlatform/pgadapter/commit/84f8bb5b37418eb107f3708e7802afeec6f4d977))
* update module golang.org/x/oauth2 to v0.29.0 ([#3144](https://github.com/GoogleCloudPlatform/pgadapter/issues/3144)) ([38832b7](https://github.com/GoogleCloudPlatform/pgadapter/commit/38832b77ecb676bf33f635d8e63b3729d4f6c886))
* update module google.golang.org/api to v0.228.0 ([#3092](https://github.com/GoogleCloudPlatform/pgadapter/issues/3092)) ([6b16867](https://github.com/GoogleCloudPlatform/pgadapter/commit/6b1686716e458130a60abc285ac92b5c1fb289f6))
* update module google.golang.org/api to v0.229.0 ([#3176](https://github.com/GoogleCloudPlatform/pgadapter/issues/3176)) ([5341bbc](https://github.com/GoogleCloudPlatform/pgadapter/commit/5341bbc672f23eb68c163aaaa2ae8aa64016e9ff))
* update module google.golang.org/api to v0.230.0 ([#3194](https://github.com/GoogleCloudPlatform/pgadapter/issues/3194)) ([a01eec5](https://github.com/GoogleCloudPlatform/pgadapter/commit/a01eec5b5818606051ccb5c920f3cb479d450686))
* update module google.golang.org/api to v0.231.0 ([#3222](https://github.com/GoogleCloudPlatform/pgadapter/issues/3222)) ([b18b0fc](https://github.com/GoogleCloudPlatform/pgadapter/commit/b18b0fc1cc5b557930020e977482fd80ae45a281))
* update spring-boot.version to v3.4.5 ([#3204](https://github.com/GoogleCloudPlatform/pgadapter/issues/3204)) ([b5c147f](https://github.com/GoogleCloudPlatform/pgadapter/commit/b5c147f4ed45f426f2543bafc52ab54de96c3eb0))


### Documentation

* add auto-generated primary key sample for Prisma ([#3085](https://github.com/GoogleCloudPlatform/pgadapter/issues/3085)) ([09bc0d2](https://github.com/GoogleCloudPlatform/pgadapter/commit/09bc0d2de07f7c034538c1fb256c057b6027cf42))
* add Prisma sample app ([#1968](https://github.com/GoogleCloudPlatform/pgadapter/issues/1968)) ([575d900](https://github.com/GoogleCloudPlatform/pgadapter/commit/575d900a9a9dc0dbd3ac31c3656baae1365bf2f9))

## [0.46.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.46.1...v0.46.2) (2025-03-23)


### Bug Fixes

* translate _prisma_migrations to prisma_migrations ([#3076](https://github.com/GoogleCloudPlatform/pgadapter/issues/3076)) ([c037501](https://github.com/GoogleCloudPlatform/pgadapter/commit/c0375017a12e48585c5a30e959868c6ae9e3e938))


### Performance Improvements

* get database dialect using multiplexed session ([2b10e08](https://github.com/GoogleCloudPlatform/pgadapter/commit/2b10e085087c8296565a91542ed0c31a6f563886))
* skip gRPC trailers for successful queries ([2b10e08](https://github.com/GoogleCloudPlatform/pgadapter/commit/2b10e085087c8296565a91542ed0c31a6f563886))


### Dependencies

* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 3a98e62 ([#3060](https://github.com/GoogleCloudPlatform/pgadapter/issues/3060)) ([d1c6f03](https://github.com/GoogleCloudPlatform/pgadapter/commit/d1c6f03d1ac4562ce6408a0e8f3fd085fbf75cf8))
* update module github.com/jackc/pgx/v5 to v5.7.3 ([#3077](https://github.com/GoogleCloudPlatform/pgadapter/issues/3077)) ([0dfa67b](https://github.com/GoogleCloudPlatform/pgadapter/commit/0dfa67b161252447d0903facf3d49f32bcde870f))

## [0.46.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.46.0...v0.46.1) (2025-03-21)


### Bug Fixes

* drop table if exists .. cascade did not work ([#3033](https://github.com/GoogleCloudPlatform/pgadapter/issues/3033)) ([fc9059d](https://github.com/GoogleCloudPlatform/pgadapter/commit/fc9059dcae91d393025959dad42ebdb9765714f8))


### Dependencies

* pin psycopg dependencies for tests ([#3035](https://github.com/GoogleCloudPlatform/pgadapter/issues/3035)) ([293926b](https://github.com/GoogleCloudPlatform/pgadapter/commit/293926be1e7294dcd797f277b96d8f37f557edfa))
* update dependency com.google.cloud.tools:jib-maven-plugin to v3.4.5 ([#3046](https://github.com/GoogleCloudPlatform/pgadapter/issues/3046)) ([de7b638](https://github.com/GoogleCloudPlatform/pgadapter/commit/de7b6389cd65d607f921f89dcaaeab6f172aeae4))
* update dependency go to v1.24.1 ([#3015](https://github.com/GoogleCloudPlatform/pgadapter/issues/3015)) ([d011f7c](https://github.com/GoogleCloudPlatform/pgadapter/commit/d011f7cf1150341273574103e38ac120567eee50))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.9.4 ([#3018](https://github.com/GoogleCloudPlatform/pgadapter/issues/3018)) ([78d7525](https://github.com/GoogleCloudPlatform/pgadapter/commit/78d7525b2aaed541455cb6e8c001008aa7d19725))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.9.5 ([#3024](https://github.com/GoogleCloudPlatform/pgadapter/issues/3024)) ([3e6e769](https://github.com/GoogleCloudPlatform/pgadapter/commit/3e6e769a16e6ff781af3f17a8d079a37f2bf9e7b))
* update dependency net.java.dev.jna:jna to v5.17.0 ([#3043](https://github.com/GoogleCloudPlatform/pgadapter/issues/3043)) ([8d7cc0c](https://github.com/GoogleCloudPlatform/pgadapter/commit/8d7cc0c93ddc54af4305c0275d32d9f37a47a64d))
* update dependency org.apache.commons:commons-csv to v1.14.0 ([#3053](https://github.com/GoogleCloudPlatform/pgadapter/issues/3053)) ([b966429](https://github.com/GoogleCloudPlatform/pgadapter/commit/b9664299822c77cfef5fe214e55c8963b8ab5cdc))
* update dependency org.hibernate.orm:hibernate-core to v6.6.10.final ([#3003](https://github.com/GoogleCloudPlatform/pgadapter/issues/3003)) ([175ab4d](https://github.com/GoogleCloudPlatform/pgadapter/commit/175ab4db05d1e63ac031db77762c643031534f8d))
* update dependency org.hibernate.orm:hibernate-core to v6.6.11.final ([#3044](https://github.com/GoogleCloudPlatform/pgadapter/issues/3044)) ([3e8b429](https://github.com/GoogleCloudPlatform/pgadapter/commit/3e8b4293e6a06e452f0ce1f7986eab7604fed9dc))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.4.4 ([#3058](https://github.com/GoogleCloudPlatform/pgadapter/issues/3058)) ([86576c9](https://github.com/GoogleCloudPlatform/pgadapter/commit/86576c9dc028bc4afcae2495078ed32bcbdbebec))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.4.4 ([#3059](https://github.com/GoogleCloudPlatform/pgadapter/issues/3059)) ([44b36bc](https://github.com/GoogleCloudPlatform/pgadapter/commit/44b36bcc680ef33593d7d0491ea7d653442d6e88))
* update dependency psycopg to v3.2.6 ([#3038](https://github.com/GoogleCloudPlatform/pgadapter/issues/3038)) ([a65d4c1](https://github.com/GoogleCloudPlatform/pgadapter/commit/a65d4c14ec24a48b55dbbfef6dd1a147d49e3555))
* update dependency psycopg-binary to v3.2.6 ([#3039](https://github.com/GoogleCloudPlatform/pgadapter/issues/3039)) ([4f778b2](https://github.com/GoogleCloudPlatform/pgadapter/commit/4f778b2985e442a23d6f690597f0ea2491ef0115))
* update dependency sqlalchemy to v2.0.39 ([#3022](https://github.com/GoogleCloudPlatform/pgadapter/issues/3022)) ([d6602e7](https://github.com/GoogleCloudPlatform/pgadapter/commit/d6602e7b8dd26e82e64a1d9db318de76fc38d09c))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 00b7134 ([#2999](https://github.com/GoogleCloudPlatform/pgadapter/issues/2999)) ([92d0d98](https://github.com/GoogleCloudPlatform/pgadapter/commit/92d0d98e901037d8fd7dc1f0b2de97c345cf3acf))
* update module github.com/docker/docker to v28.0.2+incompatible ([#3052](https://github.com/GoogleCloudPlatform/pgadapter/issues/3052)) ([87431db](https://github.com/GoogleCloudPlatform/pgadapter/commit/87431db6459a858fe01b8c0baa49badf9f565514))
* update module google.golang.org/api to v0.225.0 ([#3021](https://github.com/GoogleCloudPlatform/pgadapter/issues/3021)) ([580bbbe](https://github.com/GoogleCloudPlatform/pgadapter/commit/580bbbe18b0e33f47d5461fecab237253ac7ae27))
* update module google.golang.org/api to v0.226.0 ([#3040](https://github.com/GoogleCloudPlatform/pgadapter/issues/3040)) ([d07c8be](https://github.com/GoogleCloudPlatform/pgadapter/commit/d07c8be36900bdd7528c3145269e3a7861ee7a6a))
* update module google.golang.org/api to v0.227.0 ([#3054](https://github.com/GoogleCloudPlatform/pgadapter/issues/3054)) ([cdad0ab](https://github.com/GoogleCloudPlatform/pgadapter/commit/cdad0ab960c637cadefd060a39e79d3673816165))
* update opentelemetry.exporter.version to v0.34.0 ([#3048](https://github.com/GoogleCloudPlatform/pgadapter/issues/3048)) ([de1fbf1](https://github.com/GoogleCloudPlatform/pgadapter/commit/de1fbf1871daf65c0bd134faf101903f61a0976d))
* update spring-boot.version to v3.4.4 ([#3061](https://github.com/GoogleCloudPlatform/pgadapter/issues/3061)) ([e491874](https://github.com/GoogleCloudPlatform/pgadapter/commit/e4918747d1caceeacc371c539d15c6f1e0c1627b))


### Documentation

* add readiness probe to GKE example ([#3042](https://github.com/GoogleCloudPlatform/pgadapter/issues/3042)) ([1a17bcc](https://github.com/GoogleCloudPlatform/pgadapter/commit/1a17bcc69813ded3d3ca90d8e92b40062fddcf25))
* document serial/identity use with Hibernate ([#3007](https://github.com/GoogleCloudPlatform/pgadapter/issues/3007)) ([091d8cf](https://github.com/GoogleCloudPlatform/pgadapter/commit/091d8cfa3fe6659c005ca4671d4bbd71b96171fb))
* remove composite primary key dependency from Ruby sample ([#3010](https://github.com/GoogleCloudPlatform/pgadapter/issues/3010)) ([a00eb13](https://github.com/GoogleCloudPlatform/pgadapter/commit/a00eb13fc98eaa63146abad77655fcbb1aeefe47))
* update Ruby on Rails sample to use 'serial' ([#3009](https://github.com/GoogleCloudPlatform/pgadapter/issues/3009)) ([dec7f55](https://github.com/GoogleCloudPlatform/pgadapter/commit/dec7f55cf81144e5c8a3ecbc44914f70810b5edc))
* use serial for primary key generation for Node.js samples ([#3008](https://github.com/GoogleCloudPlatform/pgadapter/issues/3008)) ([90f9d30](https://github.com/GoogleCloudPlatform/pgadapter/commit/90f9d30a6c182e9a039e6c05c8a011d176d2f453))
* use standard startsWith query for JPA sample ([#3005](https://github.com/GoogleCloudPlatform/pgadapter/issues/3005)) ([fffacdc](https://github.com/GoogleCloudPlatform/pgadapter/commit/fffacdc0107a140d49510e6dcccb52e841ed36c4)), closes [#1386](https://github.com/GoogleCloudPlatform/pgadapter/issues/1386)

## [0.46.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.45.0...v0.46.0) (2025-03-08)


### Features

* automatically set default_sequence_kind to bit_reversed_positive ([#2937](https://github.com/GoogleCloudPlatform/pgadapter/issues/2937)) ([a311663](https://github.com/GoogleCloudPlatform/pgadapter/commit/a3116631616131f5948659e03f65c3d5ccb6425b))
* remove default like escape clauses ([#2956](https://github.com/GoogleCloudPlatform/pgadapter/issues/2956)) ([533c1d0](https://github.com/GoogleCloudPlatform/pgadapter/commit/533c1d0a977f7b887125c0c0db18268ee096aac8))


### Bug Fixes

* remove 'for update of' clauses ([#2949](https://github.com/GoogleCloudPlatform/pgadapter/issues/2949)) ([6337ba1](https://github.com/GoogleCloudPlatform/pgadapter/commit/6337ba13e70b0a0d4ba79c42fb629fe3bb1a2f37))
* replace FOR UPDATE clauses on the emulator ([#2950](https://github.com/GoogleCloudPlatform/pgadapter/issues/2950)) ([a6f8b43](https://github.com/GoogleCloudPlatform/pgadapter/commit/a6f8b43ac9e1da3c4743baa306d9f28dce3c18c0))


### Dependencies

* update dependency com.fasterxml.jackson.core:jackson-databind to v2.18.3 ([#2962](https://github.com/GoogleCloudPlatform/pgadapter/issues/2962)) ([f390304](https://github.com/GoogleCloudPlatform/pgadapter/commit/f39030420dfee768407f79a93f899c1f4fc4c877))
* update dependency django to v5.1.7 [security] ([#2990](https://github.com/GoogleCloudPlatform/pgadapter/issues/2990)) ([ee0bb8c](https://github.com/GoogleCloudPlatform/pgadapter/commit/ee0bb8c2f63f085a30c97c109d71deaf51eefbb5))
* update dependency go to v1.24.1 ([#2978](https://github.com/GoogleCloudPlatform/pgadapter/issues/2978)) ([12be602](https://github.com/GoogleCloudPlatform/pgadapter/commit/12be602b03574f5c3857cb993068c489c7474556))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.9.3 ([#2994](https://github.com/GoogleCloudPlatform/pgadapter/issues/2994)) ([f0f63ed](https://github.com/GoogleCloudPlatform/pgadapter/commit/f0f63ed0520e08f6e7e880410a3e223d4016fb53))
* update dependency io.opentelemetry:opentelemetry-bom to v1.48.0 ([#2995](https://github.com/GoogleCloudPlatform/pgadapter/issues/2995)) ([11e89cf](https://github.com/GoogleCloudPlatform/pgadapter/commit/11e89cf10f961968599a1e22705f7eef95cec5d0))
* update dependency org.checkerframework:checker-qual to v3.49.1 ([#2970](https://github.com/GoogleCloudPlatform/pgadapter/issues/2970)) ([5c33333](https://github.com/GoogleCloudPlatform/pgadapter/commit/5c33333d5495f2a0274f1d3968bd69c9b0a979e8))
* update dependency org.testcontainers:testcontainers to v1.20.6 ([#2980](https://github.com/GoogleCloudPlatform/pgadapter/issues/2980)) ([51d44bc](https://github.com/GoogleCloudPlatform/pgadapter/commit/51d44bc6675ceca218f01beb52c445d962ee6f04))
* update dependency org.testcontainers:testcontainers-bom to v1.20.6 ([#2979](https://github.com/GoogleCloudPlatform/pgadapter/issues/2979)) ([6d65945](https://github.com/GoogleCloudPlatform/pgadapter/commit/6d65945529911a4174bf967547e913954adaeb9e))
* update dependency testcontainers to v4.9.2 ([#2984](https://github.com/GoogleCloudPlatform/pgadapter/issues/2984)) ([3ab20cd](https://github.com/GoogleCloudPlatform/pgadapter/commit/3ab20cd9bec699a5952c454fed685acf14a6fb3e))
* update dependency testcontainers/testcontainers to v1 ([#2972](https://github.com/GoogleCloudPlatform/pgadapter/issues/2972)) ([dd36dc8](https://github.com/GoogleCloudPlatform/pgadapter/commit/dd36dc8d32860ab0d4c8e080dfb5608174fc92ed))
* update dependency typescript to v5.8.2 ([#2960](https://github.com/GoogleCloudPlatform/pgadapter/issues/2960)) ([7af30df](https://github.com/GoogleCloudPlatform/pgadapter/commit/7af30dfd3bb0baccd7875854e0f3648ae4b95d6d))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 02e2fa0 ([#2944](https://github.com/GoogleCloudPlatform/pgadapter/issues/2944)) ([7ab0c6f](https://github.com/GoogleCloudPlatform/pgadapter/commit/7ab0c6fd34e487753ca1bc8234900fb10ff71255))
* update golang docker tag to v1.24.1 ([#2981](https://github.com/GoogleCloudPlatform/pgadapter/issues/2981)) ([243dd8a](https://github.com/GoogleCloudPlatform/pgadapter/commit/243dd8a28d58cfc4e15c1c012d5dbeb038b90be3))
* update module cloud.google.com/go/spanner to v1.77.0 ([#2991](https://github.com/GoogleCloudPlatform/pgadapter/issues/2991)) ([2017845](https://github.com/GoogleCloudPlatform/pgadapter/commit/20178450f34f90514a96f114c9385fefe86c6ad6))
* update module golang.org/x/oauth2 to v0.28.0 ([#2983](https://github.com/GoogleCloudPlatform/pgadapter/issues/2983)) ([dd20df9](https://github.com/GoogleCloudPlatform/pgadapter/commit/dd20df95737cf6cc6d40dc581e7c8ef06e784002))
* update module google.golang.org/api to v0.224.0 ([#2988](https://github.com/GoogleCloudPlatform/pgadapter/issues/2988)) ([22ea9ff](https://github.com/GoogleCloudPlatform/pgadapter/commit/22ea9ff9917fd096a70c34e4fb4c6ba7fc12a1e6))


### Documentation

* remove some outdated limitations for SQLAlchemy 1.4 ([#2993](https://github.com/GoogleCloudPlatform/pgadapter/issues/2993)) ([4b151a9](https://github.com/GoogleCloudPlatform/pgadapter/commit/4b151a9c39751f4cdf921fe9b79a8042a467354a))
* update SQLAlchemy2 sample to use serial ([#2992](https://github.com/GoogleCloudPlatform/pgadapter/issues/2992)) ([956882a](https://github.com/GoogleCloudPlatform/pgadapter/commit/956882a9424cecbae4abb00e2645041adf9cf6f9))
* use 'serial' for primary key generation in gorm sample ([#2945](https://github.com/GoogleCloudPlatform/pgadapter/issues/2945)) ([5989f8c](https://github.com/GoogleCloudPlatform/pgadapter/commit/5989f8c48a6af3d808e84013429dec5eec04a8e8))

## [0.45.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.44.0...v0.45.0) (2025-02-27)


### Features

* support SELECT .. FOR UPDATE statements ([#2894](https://github.com/GoogleCloudPlatform/pgadapter/issues/2894)) ([f77690b](https://github.com/GoogleCloudPlatform/pgadapter/commit/f77690b150360bf08614d7a149dd7ab81d55bd7c))


### Bug Fixes

* ignore unrecognized portal name in Close messages ([#2897](https://github.com/GoogleCloudPlatform/pgadapter/issues/2897)) ([f5bc3a6](https://github.com/GoogleCloudPlatform/pgadapter/commit/f5bc3a6980dbe6b2a614f88719c3ec423561818e))


### Performance Improvements

* use last_statement optimization ([#2876](https://github.com/GoogleCloudPlatform/pgadapter/issues/2876)) ([366d1c8](https://github.com/GoogleCloudPlatform/pgadapter/commit/366d1c8a7e1dc34b6b09f36c48a4d5e05c587531))


### Dependencies

* update alpine docker tag to v3.21.3 ([#2887](https://github.com/GoogleCloudPlatform/pgadapter/issues/2887)) ([e2b7ae0](https://github.com/GoogleCloudPlatform/pgadapter/commit/e2b7ae067c810d588f1d7f05e7004bbcc1c0b56c))
* update dependency connectorx to v0.4.2 ([#2888](https://github.com/GoogleCloudPlatform/pgadapter/issues/2888)) ([d213ef9](https://github.com/GoogleCloudPlatform/pgadapter/commit/d213ef953f07c87860ef549b8d0735038b463f70))
* update dependency npgsql to 9.0.3 ([#2930](https://github.com/GoogleCloudPlatform/pgadapter/issues/2930)) ([6661606](https://github.com/GoogleCloudPlatform/pgadapter/commit/66616067c47eb15157f6d120c3e79b571187de97))
* update dependency org.hibernate.orm:hibernate-core to v6.6.8.final ([#2889](https://github.com/GoogleCloudPlatform/pgadapter/issues/2889)) ([6ad67e4](https://github.com/GoogleCloudPlatform/pgadapter/commit/6ad67e463bcceb6f8fca1980ee4c258b2c97dfdd))
* update dependency org.hibernate.orm:hibernate-core to v6.6.9.final ([#2919](https://github.com/GoogleCloudPlatform/pgadapter/issues/2919)) ([3c001e2](https://github.com/GoogleCloudPlatform/pgadapter/commit/3c001e2b699f79c12da9efe0d178b1feca9152cb))
* update dependency org.liquibase:liquibase-maven-plugin to v4.31.1 ([#2891](https://github.com/GoogleCloudPlatform/pgadapter/issues/2891)) ([4de7c34](https://github.com/GoogleCloudPlatform/pgadapter/commit/4de7c34d24c1d31230a60bad9f40934db539500f))
* update dependency org.postgresql:postgresql to v42.7.5 ([#2754](https://github.com/GoogleCloudPlatform/pgadapter/issues/2754)) ([ef7c337](https://github.com/GoogleCloudPlatform/pgadapter/commit/ef7c337535632b87a9fdcae107a22cd364af349f))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.4.3 ([#2906](https://github.com/GoogleCloudPlatform/pgadapter/issues/2906)) ([db09360](https://github.com/GoogleCloudPlatform/pgadapter/commit/db0936000848a2da9393552a4446a74bcae3ce10))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.4.3 ([#2907](https://github.com/GoogleCloudPlatform/pgadapter/issues/2907)) ([6f5c9ab](https://github.com/GoogleCloudPlatform/pgadapter/commit/6f5c9ab1c9b3fe0748f4dc985194d6233efd5408))
* update dependency org.testcontainers:testcontainers to v1.20.5 ([#2911](https://github.com/GoogleCloudPlatform/pgadapter/issues/2911)) ([b4cd799](https://github.com/GoogleCloudPlatform/pgadapter/commit/b4cd799f1f217eda5a9eb39acc2ffeeeb4573ebd))
* update dependency org.testcontainers:testcontainers-bom to v1.20.5 ([#2900](https://github.com/GoogleCloudPlatform/pgadapter/issues/2900)) ([65205a0](https://github.com/GoogleCloudPlatform/pgadapter/commit/65205a08f117c43f8715534579aba81831557edb))
* update dependency psycopg to v3.2.5 ([#2917](https://github.com/GoogleCloudPlatform/pgadapter/issues/2917)) ([ff25fe8](https://github.com/GoogleCloudPlatform/pgadapter/commit/ff25fe83c7313e5a16bdc9a0bc7402d958261017))
* update dependency psycopg-binary to v3.2.5 ([#2918](https://github.com/GoogleCloudPlatform/pgadapter/issues/2918)) ([7d31958](https://github.com/GoogleCloudPlatform/pgadapter/commit/7d31958204723e608a05d3a5f2a31796e3ec0fa8))
* update dependency testcontainers to 4.3.0 ([#2933](https://github.com/GoogleCloudPlatform/pgadapter/issues/2933)) ([fe1f360](https://github.com/GoogleCloudPlatform/pgadapter/commit/fe1f360b1fcf06edb17a894ca403c632075123fa))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 0bb9b9e ([#2873](https://github.com/GoogleCloudPlatform/pgadapter/issues/2873)) ([bfe737e](https://github.com/GoogleCloudPlatform/pgadapter/commit/bfe737e3e2eb475409d03cceb128ddd8cdbd4f2a))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 6661606 ([#2938](https://github.com/GoogleCloudPlatform/pgadapter/issues/2938)) ([02e2fa0](https://github.com/GoogleCloudPlatform/pgadapter/commit/02e2fa03c9449da6669c8ab4a22a86621bba6c75))
* update module cloud.google.com/go/spanner to v1.76.1 ([#2910](https://github.com/GoogleCloudPlatform/pgadapter/issues/2910)) ([d02d5a5](https://github.com/GoogleCloudPlatform/pgadapter/commit/d02d5a594794f61b827cf604fed1e96741513650))
* update module github.com/docker/docker to v28 ([#2901](https://github.com/GoogleCloudPlatform/pgadapter/issues/2901)) ([ea48db2](https://github.com/GoogleCloudPlatform/pgadapter/commit/ea48db2d2374848c80b6e949edd5c605cb51bba4))
* update module github.com/docker/docker to v28.0.1+incompatible ([#2939](https://github.com/GoogleCloudPlatform/pgadapter/issues/2939)) ([f184638](https://github.com/GoogleCloudPlatform/pgadapter/commit/f18463839f23136d475cf32a72d9c46cb5d838d8))
* update module golang.org/x/oauth2 to v0.27.0 ([#2928](https://github.com/GoogleCloudPlatform/pgadapter/issues/2928)) ([b280e2b](https://github.com/GoogleCloudPlatform/pgadapter/commit/b280e2b052491b2b8c0c1c020cbcb1303b4ed223))
* update module google.golang.org/api to v0.222.0 ([#2898](https://github.com/GoogleCloudPlatform/pgadapter/issues/2898)) ([bded61c](https://github.com/GoogleCloudPlatform/pgadapter/commit/bded61cfa8c0f63e54bdc0e3db403b319a8e72bb))
* update module google.golang.org/api to v0.223.0 ([#2936](https://github.com/GoogleCloudPlatform/pgadapter/issues/2936)) ([e84b00e](https://github.com/GoogleCloudPlatform/pgadapter/commit/e84b00e7d59572ffeba3c51d32bfa234fd2199ac))
* update spring-boot.version to v3.4.3 ([#2908](https://github.com/GoogleCloudPlatform/pgadapter/issues/2908)) ([5bb5d2f](https://github.com/GoogleCloudPlatform/pgadapter/commit/5bb5d2f5e9a4e09495a826970bd511401ef5f351))

## [0.44.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.43.0...v0.44.0) (2025-02-14)


### Features

* default setting for project and instance for external hosts ([#2856](https://github.com/GoogleCloudPlatform/pgadapter/issues/2856)) ([99cd564](https://github.com/GoogleCloudPlatform/pgadapter/commit/99cd564e518259693f156a80fc1dcca30ca06229))


### Bug Fixes

* query replacement for JDBC getColumns() ([#2855](https://github.com/GoogleCloudPlatform/pgadapter/issues/2855)) ([b1c4338](https://github.com/GoogleCloudPlatform/pgadapter/commit/b1c433805a3dbacdb4412d57bd671c97c66da398))


### Performance Improvements

* withstand connect storms ([#1414](https://github.com/GoogleCloudPlatform/pgadapter/issues/1414)) ([aa8513f](https://github.com/GoogleCloudPlatform/pgadapter/commit/aa8513f5c47add4f04b5ea8ba6e0c5856a63bd14))


### Dependencies

* update dependency go to v1.24.0 ([#2867](https://github.com/GoogleCloudPlatform/pgadapter/issues/2867)) ([053150f](https://github.com/GoogleCloudPlatform/pgadapter/commit/053150f3f456214513770149768501687f13965f))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.9.2 ([#2875](https://github.com/GoogleCloudPlatform/pgadapter/issues/2875)) ([fa6939d](https://github.com/GoogleCloudPlatform/pgadapter/commit/fa6939dd284406d0069ab9e50b4a18f50bda1950))
* update dependency io.opentelemetry:opentelemetry-bom to v1.47.0 ([#2858](https://github.com/GoogleCloudPlatform/pgadapter/issues/2858)) ([caa5b0e](https://github.com/GoogleCloudPlatform/pgadapter/commit/caa5b0e0d9fc890b1456e9838f9e72c5e147af34))
* update dependency microsoft.net.test.sdk to 17.13.0 ([#2861](https://github.com/GoogleCloudPlatform/pgadapter/issues/2861)) ([bb17532](https://github.com/GoogleCloudPlatform/pgadapter/commit/bb17532a93e051eb286a2b222a15b181fdf7d15e))
* update dependency nunit3testadapter to v5 ([#2857](https://github.com/GoogleCloudPlatform/pgadapter/issues/2857)) ([5984399](https://github.com/GoogleCloudPlatform/pgadapter/commit/59843990027b0417941ee6fcff98249568b2705f))
* update dependency org.hibernate.orm:hibernate-core to v6.6.7.final ([#2863](https://github.com/GoogleCloudPlatform/pgadapter/issues/2863)) ([fdf9668](https://github.com/GoogleCloudPlatform/pgadapter/commit/fdf9668542ca115675965408aed5789d07d161fe))
* update dependency phpunit/phpunit to v12 ([#2854](https://github.com/GoogleCloudPlatform/pgadapter/issues/2854)) ([c16c69a](https://github.com/GoogleCloudPlatform/pgadapter/commit/c16c69ac1e8955ac6ee64e43ac49688f8fc2ffd4))
* update dependency sqlalchemy to v2.0.38 ([#2853](https://github.com/GoogleCloudPlatform/pgadapter/issues/2853)) ([a94a81f](https://github.com/GoogleCloudPlatform/pgadapter/commit/a94a81f886e5795958558b83db3fb9b8c51f1b68))
* update dependency testcontainers to 4.2.0 ([#2866](https://github.com/GoogleCloudPlatform/pgadapter/issues/2866)) ([b85b2e0](https://github.com/GoogleCloudPlatform/pgadapter/commit/b85b2e07541fca4b3844b280fdcf7329bc10c534))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 08cb84e ([#2828](https://github.com/GoogleCloudPlatform/pgadapter/issues/2828)) ([1a5cd81](https://github.com/GoogleCloudPlatform/pgadapter/commit/1a5cd81bccdd1a070fd48c256345a1b4b2fa1f6c))
* update golang docker tag ([#2871](https://github.com/GoogleCloudPlatform/pgadapter/issues/2871)) ([0bb9b9e](https://github.com/GoogleCloudPlatform/pgadapter/commit/0bb9b9ee047b6099d940d95c9a1e47b85386b09c))
* update module google.golang.org/api to v0.221.0 ([#2872](https://github.com/GoogleCloudPlatform/pgadapter/issues/2872)) ([c834802](https://github.com/GoogleCloudPlatform/pgadapter/commit/c8348023b8a6292888b5dca62872951fed124dd1))


### Documentation

* add PHP snippets sample runner ([#2874](https://github.com/GoogleCloudPlatform/pgadapter/issues/2874)) ([0ab9be5](https://github.com/GoogleCloudPlatform/pgadapter/commit/0ab9be57358307d9e48bdc36f8200041aa00bd3c))

## [0.43.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.42.3...v0.43.0) (2025-02-06)


### Features

* mTLS support for external hosts ([#2796](https://github.com/GoogleCloudPlatform/pgadapter/issues/2796)) ([deb3f9e](https://github.com/GoogleCloudPlatform/pgadapter/commit/deb3f9ed56611b0f554931df366c2ab5399a330c))
* support all 'spanner.*' options in pg_settings ([#2229](https://github.com/GoogleCloudPlatform/pgadapter/issues/2229)) ([ffeedd2](https://github.com/GoogleCloudPlatform/pgadapter/commit/ffeedd21bf6c687e99c6eaff862da7371651d808))


### Bug Fixes

* replace current_database() = '..' clauses ([#2788](https://github.com/GoogleCloudPlatform/pgadapter/issues/2788)) ([ef99d80](https://github.com/GoogleCloudPlatform/pgadapter/commit/ef99d80ee0150ca8922ca581e28a2739b8ce7910))


### Dependencies

* update dependency commons-codec:commons-codec to v1.18.0 ([#2815](https://github.com/GoogleCloudPlatform/pgadapter/issues/2815)) ([64ae518](https://github.com/GoogleCloudPlatform/pgadapter/commit/64ae51807667fdc7513bf972302774a07b44af84))
* update dependency connectorx to v0.4.1 ([#2805](https://github.com/GoogleCloudPlatform/pgadapter/issues/2805)) ([f7e6b23](https://github.com/GoogleCloudPlatform/pgadapter/commit/f7e6b237a40c55721f52489183a668c3015dbb1e))
* update dependency coverlet.collector to 6.0.4 ([#2787](https://github.com/GoogleCloudPlatform/pgadapter/issues/2787)) ([c437ccd](https://github.com/GoogleCloudPlatform/pgadapter/commit/c437ccd2cd8bb6e74fc62fa9b809a04658337a8f))
* update dependency django to v5.1.6 ([#2841](https://github.com/GoogleCloudPlatform/pgadapter/issues/2841)) ([e0e933b](https://github.com/GoogleCloudPlatform/pgadapter/commit/e0e933be0f6b504e8a454f2828c917972b21bdab))
* update dependency go to v1.23.6 ([#2836](https://github.com/GoogleCloudPlatform/pgadapter/issues/2836)) ([60b4203](https://github.com/GoogleCloudPlatform/pgadapter/commit/60b4203aacdf7c64aea530af190b7b419d3fdd4a))
* update dependency google.auth to v2.38.0 ([#2795](https://github.com/GoogleCloudPlatform/pgadapter/issues/2795)) ([b22c097](https://github.com/GoogleCloudPlatform/pgadapter/commit/b22c097610e0c17573aeb3eb2a644b18a9672d44))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.9.1 ([#2833](https://github.com/GoogleCloudPlatform/pgadapter/issues/2833)) ([daeafb7](https://github.com/GoogleCloudPlatform/pgadapter/commit/daeafb7bec5fa49b4e34f724e87fdc0be8b62912))
* update dependency org.checkerframework:checker-qual to v3.49.0 ([#2834](https://github.com/GoogleCloudPlatform/pgadapter/issues/2834)) ([0ff02d0](https://github.com/GoogleCloudPlatform/pgadapter/commit/0ff02d0998670f1738180fce10cb5316ab521d4d))
* update dependency org.hibernate.orm:hibernate-core to v6.6.5.final ([#2784](https://github.com/GoogleCloudPlatform/pgadapter/issues/2784)) ([29e1bba](https://github.com/GoogleCloudPlatform/pgadapter/commit/29e1bbaa836031150ee3f1984223cd76efaa1d9f))
* update dependency org.hibernate.orm:hibernate-core to v6.6.6.final ([#2826](https://github.com/GoogleCloudPlatform/pgadapter/issues/2826)) ([7c0e64f](https://github.com/GoogleCloudPlatform/pgadapter/commit/7c0e64f7d03c68c18d66a6638db4c49e765a75da))
* update dependency org.jetbrains.kotlin:kotlin-stdlib-jdk8 to v2.1.10 ([#2813](https://github.com/GoogleCloudPlatform/pgadapter/issues/2813)) ([dde083c](https://github.com/GoogleCloudPlatform/pgadapter/commit/dde083c656e2e588e4abcace716c0373414f45da))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.4.2 ([#2798](https://github.com/GoogleCloudPlatform/pgadapter/issues/2798)) ([0b4dedb](https://github.com/GoogleCloudPlatform/pgadapter/commit/0b4dedb7e95a31ba752bae7f223a32f0880d4887))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.4.2 ([#2799](https://github.com/GoogleCloudPlatform/pgadapter/issues/2799)) ([8f5777c](https://github.com/GoogleCloudPlatform/pgadapter/commit/8f5777cf6ca1c6a90bb4b64873499c14209ff9e0))
* update dependency pytz to v2025 ([#2823](https://github.com/GoogleCloudPlatform/pgadapter/issues/2823)) ([9325613](https://github.com/GoogleCloudPlatform/pgadapter/commit/932561374da7fd3159fb73543487cd7120cc12f7))
* update dependency testcontainers to v4.9.1 ([#2790](https://github.com/GoogleCloudPlatform/pgadapter/issues/2790)) ([2fdb858](https://github.com/GoogleCloudPlatform/pgadapter/commit/2fdb8589e754fc4e1d75ca4ce5fe73403eaf6841))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 2f0907d ([#2807](https://github.com/GoogleCloudPlatform/pgadapter/issues/2807)) ([a92ef5a](https://github.com/GoogleCloudPlatform/pgadapter/commit/a92ef5a36fc7e58b3fe26147a39db567ca2adb92))
* update golang docker tag to v1.23.6 ([#2839](https://github.com/GoogleCloudPlatform/pgadapter/issues/2839)) ([3907bb8](https://github.com/GoogleCloudPlatform/pgadapter/commit/3907bb835eea302c8ebed436a7cb342e461d5ca6))
* update module cloud.google.com/go/spanner to v1.75.0 ([#2821](https://github.com/GoogleCloudPlatform/pgadapter/issues/2821)) ([9cf3318](https://github.com/GoogleCloudPlatform/pgadapter/commit/9cf3318f9d25670be6f1cae9594b615ce440b4b8))
* update module github.com/docker/docker to v27.5.1+incompatible ([#2793](https://github.com/GoogleCloudPlatform/pgadapter/issues/2793)) ([f867a88](https://github.com/GoogleCloudPlatform/pgadapter/commit/f867a885e8cff05f40bb7ab1a7fc0eed271d9c3a))
* update module github.com/golang-migrate/migrate/v4 to v4.18.2 ([#2811](https://github.com/GoogleCloudPlatform/pgadapter/issues/2811)) ([d50a58b](https://github.com/GoogleCloudPlatform/pgadapter/commit/d50a58b8990bb9ac0f8b08e8b7b1121bbc136143))
* update module golang.org/x/oauth2 to v0.26.0 ([#2837](https://github.com/GoogleCloudPlatform/pgadapter/issues/2837)) ([4fc9785](https://github.com/GoogleCloudPlatform/pgadapter/commit/4fc978563f6fd64953089be68da6926bdd5dd598))
* update module google.golang.org/api to v0.218.0 ([#2794](https://github.com/GoogleCloudPlatform/pgadapter/issues/2794)) ([33fbfdb](https://github.com/GoogleCloudPlatform/pgadapter/commit/33fbfdb38e59781c69f82f9ed55d6a86ee25d9aa))
* update module google.golang.org/api to v0.220.0 ([#2819](https://github.com/GoogleCloudPlatform/pgadapter/issues/2819)) ([b5af2ed](https://github.com/GoogleCloudPlatform/pgadapter/commit/b5af2ed56f68f99b7c7f68148f395f6c1fd2eb31))
* update spring-boot.version to v3.4.2 ([#2800](https://github.com/GoogleCloudPlatform/pgadapter/issues/2800)) ([85af64c](https://github.com/GoogleCloudPlatform/pgadapter/commit/85af64c8d5adaab5663da8154acfad7acc2037f4))

## [0.42.3](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.42.2...v0.42.3) (2025-01-18)


### Dependencies

* update alpine docker tag to v3.21.1 ([#2704](https://github.com/GoogleCloudPlatform/pgadapter/issues/2704)) ([4d2510b](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d2510b15cdcc989eb0bc447530004d59a44617f))
* update alpine docker tag to v3.21.2 ([#2722](https://github.com/GoogleCloudPlatform/pgadapter/issues/2722)) ([536413c](https://github.com/GoogleCloudPlatform/pgadapter/commit/536413cda6b1f253ee36f1da39765c74dffe2a17))
* update dependency django to v5.1.5 [security] ([#2755](https://github.com/GoogleCloudPlatform/pgadapter/issues/2755)) ([9dc5ece](https://github.com/GoogleCloudPlatform/pgadapter/commit/9dc5ecec0ebdc25349115915658a883921c0c520))
* update dependency go to v1.23.5 ([#2771](https://github.com/GoogleCloudPlatform/pgadapter/issues/2771)) ([1bf2007](https://github.com/GoogleCloudPlatform/pgadapter/commit/1bf20076a8dafdac351537cfd945a9bba5ddcefd))
* update dependency io.opentelemetry:opentelemetry-bom to v1.46.0 ([#2739](https://github.com/GoogleCloudPlatform/pgadapter/issues/2739)) ([267c53e](https://github.com/GoogleCloudPlatform/pgadapter/commit/267c53e4b54f961be9aaa032c221c49f371b6988))
* update dependency nunit.analyzers to 4.6.0 ([#2729](https://github.com/GoogleCloudPlatform/pgadapter/issues/2729)) ([402bf2d](https://github.com/GoogleCloudPlatform/pgadapter/commit/402bf2da33f78185e066e97ca192ae4cbac4c288))
* update dependency org.apache.commons:commons-csv to v1.13.0 ([#2738](https://github.com/GoogleCloudPlatform/pgadapter/issues/2738)) ([3039967](https://github.com/GoogleCloudPlatform/pgadapter/commit/3039967f7281f91d5c2d29738ab5350314cbef12))
* update dependency org.liquibase:liquibase-maven-plugin to v4.31.0 ([#2775](https://github.com/GoogleCloudPlatform/pgadapter/issues/2775)) ([9e5f7ad](https://github.com/GoogleCloudPlatform/pgadapter/commit/9e5f7ad2307b6fe477baa8b66752c174cb01f71a))
* update dependency psycopg to v3.2.4 ([#2758](https://github.com/GoogleCloudPlatform/pgadapter/issues/2758)) ([6b73824](https://github.com/GoogleCloudPlatform/pgadapter/commit/6b73824ceb0e6b7485e1926130115e8704b45010))
* update dependency psycopg-binary to v3.2.4 ([#2759](https://github.com/GoogleCloudPlatform/pgadapter/issues/2759)) ([44d28c7](https://github.com/GoogleCloudPlatform/pgadapter/commit/44d28c79560c81203b1572457d8ce83cf1275b77))
* update dependency sqlalchemy to v2.0.37 ([#2730](https://github.com/GoogleCloudPlatform/pgadapter/issues/2730)) ([d585621](https://github.com/GoogleCloudPlatform/pgadapter/commit/d58562157c03a75d7cba62ca5c268e800def19e8))
* update dependency typescript to v5.7.3 ([#2723](https://github.com/GoogleCloudPlatform/pgadapter/issues/2723)) ([c831073](https://github.com/GoogleCloudPlatform/pgadapter/commit/c8310736f03a2d05243788ecf052814c5dc3bef4))
* update golang docker tag to v1.23.5 ([#2772](https://github.com/GoogleCloudPlatform/pgadapter/issues/2772)) ([76a4dc7](https://github.com/GoogleCloudPlatform/pgadapter/commit/76a4dc7d3241ea66cbafcca456bcf79f2e59de8e))
* update module github.com/docker/docker to v27.5.0+incompatible ([#2744](https://github.com/GoogleCloudPlatform/pgadapter/issues/2744)) ([0e96f3c](https://github.com/GoogleCloudPlatform/pgadapter/commit/0e96f3c1b2b14fecefa8c12e39c54a8cb8a9aaea))
* update module github.com/testcontainers/testcontainers-go to v0.35.0 ([#2732](https://github.com/GoogleCloudPlatform/pgadapter/issues/2732)) ([9065c73](https://github.com/GoogleCloudPlatform/pgadapter/commit/9065c73e9b999c44bf27764b39fd4942a909b0c7))
* update module github.com/testcontainers/testcontainers-go/modules/postgres to v0.35.0 ([#2733](https://github.com/GoogleCloudPlatform/pgadapter/issues/2733)) ([3dda665](https://github.com/GoogleCloudPlatform/pgadapter/commit/3dda66527d11a22101dfec971c1c4ed2f69d7f2b))
* update module google.golang.org/api to v0.215.0 ([#2705](https://github.com/GoogleCloudPlatform/pgadapter/issues/2705)) ([ded2638](https://github.com/GoogleCloudPlatform/pgadapter/commit/ded26385b926a5006295ecb247dd04f4cf3733f4))
* update module google.golang.org/api to v0.216.0 ([#2726](https://github.com/GoogleCloudPlatform/pgadapter/issues/2726)) ([6948c4c](https://github.com/GoogleCloudPlatform/pgadapter/commit/6948c4c4d2bc99d2d93cfa46563dd162aa80ac8e))
* update module google.golang.org/api to v0.217.0 ([#2776](https://github.com/GoogleCloudPlatform/pgadapter/issues/2776)) ([71d724b](https://github.com/GoogleCloudPlatform/pgadapter/commit/71d724b6fcc682406dd607bbb8896ace3005d165))


### Documentation

* add PHP snippets ([#2718](https://github.com/GoogleCloudPlatform/pgadapter/issues/2718)) ([a68ea20](https://github.com/GoogleCloudPlatform/pgadapter/commit/a68ea20bbd9a2240f805ac8a552efd09870bb093))
* fix typo in allow_shutdown_statement documentation ([#2774](https://github.com/GoogleCloudPlatform/pgadapter/issues/2774)) ([4ae29f8](https://github.com/GoogleCloudPlatform/pgadapter/commit/4ae29f8ef44b4c48616427dda0ca96b43f6008ce)), closes [#2701](https://github.com/GoogleCloudPlatform/pgadapter/issues/2701)

## [0.42.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.42.1...v0.42.2) (2025-01-05)


### Bug Fixes

* update secret project to new release kokoro release project ([#2666](https://github.com/GoogleCloudPlatform/pgadapter/issues/2666)) ([408d17e](https://github.com/GoogleCloudPlatform/pgadapter/commit/408d17ecc154773dd449eba2fd5fd2e34cb7e499))


### Dependencies

* update dependency activerecord to v8 ([#2524](https://github.com/GoogleCloudPlatform/pgadapter/issues/2524)) ([d1bf48b](https://github.com/GoogleCloudPlatform/pgadapter/commit/d1bf48b2027aefef7ba486a90b25e8ab0db63878))
* update dependency coverlet.collector to 6.0.3 ([#2692](https://github.com/GoogleCloudPlatform/pgadapter/issues/2692)) ([b554b94](https://github.com/GoogleCloudPlatform/pgadapter/commit/b554b94f49f24e60d0a5dcab83e3c9050c8ec101))
* update dependency net.java.dev.jna:jna to v5.16.0 ([#2673](https://github.com/GoogleCloudPlatform/pgadapter/issues/2673)) ([3b20021](https://github.com/GoogleCloudPlatform/pgadapter/commit/3b2002114236928390d0894293c4b2327b612f0c))
* update dependency npgsql to v9 ([#2679](https://github.com/GoogleCloudPlatform/pgadapter/issues/2679)) ([b61d60b](https://github.com/GoogleCloudPlatform/pgadapter/commit/b61d60bc4d26a67211b17ceea65dc8c98ff3f519))
* update dependency nunit to 4.3.1 ([#2669](https://github.com/GoogleCloudPlatform/pgadapter/issues/2669)) ([9296928](https://github.com/GoogleCloudPlatform/pgadapter/commit/9296928d5fe48f728b3d360168a7c22c45ea5331))
* update dependency nunit to 4.3.2 ([#2690](https://github.com/GoogleCloudPlatform/pgadapter/issues/2690)) ([286f1e6](https://github.com/GoogleCloudPlatform/pgadapter/commit/286f1e68516aced8d98495b47307f61a2f346169))
* update dependency nunit.analyzers to 4.5.0 ([#2674](https://github.com/GoogleCloudPlatform/pgadapter/issues/2674)) ([6d3fb82](https://github.com/GoogleCloudPlatform/pgadapter/commit/6d3fb82357e8d4fad16c96848215761fb13413e5))
* update dependency org.checkerframework:checker-qual to v3.48.4 ([#2695](https://github.com/GoogleCloudPlatform/pgadapter/issues/2695)) ([8ecbd8e](https://github.com/GoogleCloudPlatform/pgadapter/commit/8ecbd8ecd18fcecaba0a1ed8e53cd3f12cb394ad))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 3850604 ([#2676](https://github.com/GoogleCloudPlatform/pgadapter/issues/2676)) ([a51da63](https://github.com/GoogleCloudPlatform/pgadapter/commit/a51da63fb02a21b84ca46074e83e37dfb449361a))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to a51da63 ([#2687](https://github.com/GoogleCloudPlatform/pgadapter/issues/2687)) ([62ff2db](https://github.com/GoogleCloudPlatform/pgadapter/commit/62ff2db68341eb3af178389b3906242c30e2aafb))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to b554b94 ([#2694](https://github.com/GoogleCloudPlatform/pgadapter/issues/2694)) ([77df07e](https://github.com/GoogleCloudPlatform/pgadapter/commit/77df07e00c7bb7b302d4f88f86d652c8ec642136))
* update module github.com/jackc/pgx/v5 to v5.7.2 ([#2670](https://github.com/GoogleCloudPlatform/pgadapter/issues/2670)) ([3574b33](https://github.com/GoogleCloudPlatform/pgadapter/commit/3574b337f071bc3c05691b34e6e3b54070c3d473))
* update module golang.org/x/oauth2 to v0.25.0 ([#2698](https://github.com/GoogleCloudPlatform/pgadapter/issues/2698)) ([d7ff9d4](https://github.com/GoogleCloudPlatform/pgadapter/commit/d7ff9d4078152f515df5d78b4fe16df9735ad3f2))
* update module google.golang.org/api to v0.214.0 ([#2667](https://github.com/GoogleCloudPlatform/pgadapter/issues/2667)) ([b97b218](https://github.com/GoogleCloudPlatform/pgadapter/commit/b97b218ca70b752ac86b960a34cf88ebf661be0c))


### Documentation

* add example for setting statement tag as comment ([#2677](https://github.com/GoogleCloudPlatform/pgadapter/issues/2677)) ([3850604](https://github.com/GoogleCloudPlatform/pgadapter/commit/38506045c664029d584561469599bef791e64a63))

## [0.42.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.42.0...v0.42.1) (2024-12-19)


### Bug Fixes

* skip credentials check when using emulator ([#2652](https://github.com/GoogleCloudPlatform/pgadapter/issues/2652)) ([99102c6](https://github.com/GoogleCloudPlatform/pgadapter/commit/99102c69372f4c144bbe8d8213f0b710118141fb))


### Performance Improvements

* use direct executor for connections ([#2645](https://github.com/GoogleCloudPlatform/pgadapter/issues/2645)) ([1d4b4da](https://github.com/GoogleCloudPlatform/pgadapter/commit/1d4b4da5566ff8a87683beceeb0bedc3ca403314))


### Dependencies

* update dependency google.auth to v2.37.0 ([#2636](https://github.com/GoogleCloudPlatform/pgadapter/issues/2636)) ([8d2039c](https://github.com/GoogleCloudPlatform/pgadapter/commit/8d2039c30f9304c70e4ff631789d9fe9697e81fc))
* update dependency io.opentelemetry:opentelemetry-bom to v1.45.0 ([#2607](https://github.com/GoogleCloudPlatform/pgadapter/issues/2607)) ([bffcff4](https://github.com/GoogleCloudPlatform/pgadapter/commit/bffcff4bb46e3063716d43d401c992baa2d3351c))
* update dependency nunit to 4.3.0 ([#2640](https://github.com/GoogleCloudPlatform/pgadapter/issues/2640)) ([54a5436](https://github.com/GoogleCloudPlatform/pgadapter/commit/54a54365d3b06cdf7cb1c5e9c985fd12e21b2dbd))
* update dependency org.apache.commons:commons-text to v1.13.0 ([#2644](https://github.com/GoogleCloudPlatform/pgadapter/issues/2644)) ([3dbb8e6](https://github.com/GoogleCloudPlatform/pgadapter/commit/3dbb8e6dcf959b0e092b085c72804b6c452e677a))
* update dependency org.hibernate.orm:hibernate-core to v6.6.4.final ([#2655](https://github.com/GoogleCloudPlatform/pgadapter/issues/2655)) ([9dac4b4](https://github.com/GoogleCloudPlatform/pgadapter/commit/9dac4b47f9164622a45db7c78782fe64c06d9036))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.4.1 ([#2659](https://github.com/GoogleCloudPlatform/pgadapter/issues/2659)) ([9403e36](https://github.com/GoogleCloudPlatform/pgadapter/commit/9403e363f6a291f1bd125812ee03fff838a66c6a))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.4.1 ([#2660](https://github.com/GoogleCloudPlatform/pgadapter/issues/2660)) ([6ecb8a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/6ecb8a8717a95e9b649d4adae4140ee20b973e6d))
* update dependency testcontainers ([#2620](https://github.com/GoogleCloudPlatform/pgadapter/issues/2620)) ([d0dbd17](https://github.com/GoogleCloudPlatform/pgadapter/commit/d0dbd178a2eac80cde3ee0f2669c08c3ecc556e6))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to d93383e ([#2650](https://github.com/GoogleCloudPlatform/pgadapter/issues/2650)) ([a0368a9](https://github.com/GoogleCloudPlatform/pgadapter/commit/a0368a9b36a086f34fbb325ac79a4744dc0e6b19))
* update module github.com/docker/docker to v27.4.0+incompatible ([#2618](https://github.com/GoogleCloudPlatform/pgadapter/issues/2618)) ([82c94c0](https://github.com/GoogleCloudPlatform/pgadapter/commit/82c94c0113253d632f6a8fb69547be351c8fdf3d))
* update module github.com/docker/docker to v27.4.1+incompatible ([#2651](https://github.com/GoogleCloudPlatform/pgadapter/issues/2651)) ([b4fe3b6](https://github.com/GoogleCloudPlatform/pgadapter/commit/b4fe3b695fa8b41647dca7bf70fe60282b8899b8))
* update module google.golang.org/api to v0.213.0 ([#2647](https://github.com/GoogleCloudPlatform/pgadapter/issues/2647)) ([5ac1dd4](https://github.com/GoogleCloudPlatform/pgadapter/commit/5ac1dd4cfadf120f5e3a0ee2fc4635bc46e3f8d6))
* update module gorm.io/datatypes to v1.2.5 ([#2612](https://github.com/GoogleCloudPlatform/pgadapter/issues/2612)) ([09e45d2](https://github.com/GoogleCloudPlatform/pgadapter/commit/09e45d27f8fcf457f8f3cd94de171ecc777b8586))
* update postgres docker tag to v17 ([#2382](https://github.com/GoogleCloudPlatform/pgadapter/issues/2382)) ([e05abb4](https://github.com/GoogleCloudPlatform/pgadapter/commit/e05abb40e9024a5da3a56e756d0d0bff4290b5c9))
* update spring-boot.version to v3.4.1 ([#2662](https://github.com/GoogleCloudPlatform/pgadapter/issues/2662)) ([7b42dd4](https://github.com/GoogleCloudPlatform/pgadapter/commit/7b42dd4367cc0d663faccd0086862580ef4d7eaf))

## [0.42.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.41.0...v0.42.0) (2024-12-06)


### Features

* automatic fallback to Partitioned DML ([#2593](https://github.com/GoogleCloudPlatform/pgadapter/issues/2593)) ([3d0c471](https://github.com/GoogleCloudPlatform/pgadapter/commit/3d0c471e1d2171bba98673ada84e5c36a5752e47))


### Bug Fixes

* only allow user and service account credentials ([#2603](https://github.com/GoogleCloudPlatform/pgadapter/issues/2603)) ([632e3c7](https://github.com/GoogleCloudPlatform/pgadapter/commit/632e3c79d52d6907433d746714ac8a755ded2d88))


### Dependencies

* update alpine docker tag ([#2592](https://github.com/GoogleCloudPlatform/pgadapter/issues/2592)) ([cdb657e](https://github.com/GoogleCloudPlatform/pgadapter/commit/cdb657ef88a08eeb9a9361f19e65fa62e9af4fd6))
* update codecov/codecov-action action to v5 ([#2539](https://github.com/GoogleCloudPlatform/pgadapter/issues/2539)) ([9bf0432](https://github.com/GoogleCloudPlatform/pgadapter/commit/9bf0432d17b9b39cafdb0bee24915f4350d419d6))
* update dependency django to v5.1.4 ([#2588](https://github.com/GoogleCloudPlatform/pgadapter/issues/2588)) ([4df853f](https://github.com/GoogleCloudPlatform/pgadapter/commit/4df853f5ec169c63d0d92a13c3a948243a1a7ebd))
* update dependency flask to v3.1.0 ([#2532](https://github.com/GoogleCloudPlatform/pgadapter/issues/2532)) ([b5f7e0c](https://github.com/GoogleCloudPlatform/pgadapter/commit/b5f7e0ca8d380bcb28f57a8ebe876d3a37767a63))
* update dependency go to v1.23.4 ([#2581](https://github.com/GoogleCloudPlatform/pgadapter/issues/2581)) ([28d424d](https://github.com/GoogleCloudPlatform/pgadapter/commit/28d424d961a7164f841f8fdcc1281df330d15bff))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.9.0 ([#2528](https://github.com/GoogleCloudPlatform/pgadapter/issues/2528)) ([02cab1d](https://github.com/GoogleCloudPlatform/pgadapter/commit/02cab1d8e57b04470e433a47905b93b7956c1069))
* update dependency io.opentelemetry:opentelemetry-bom to v1.44.1 ([#2526](https://github.com/GoogleCloudPlatform/pgadapter/issues/2526)) ([cbb22ee](https://github.com/GoogleCloudPlatform/pgadapter/commit/cbb22eeb13a73ce3e462068ab052bbd4a6081c14))
* update dependency microsoft.net.test.sdk to 17.12.0 ([#2600](https://github.com/GoogleCloudPlatform/pgadapter/issues/2600)) ([a06c023](https://github.com/GoogleCloudPlatform/pgadapter/commit/a06c023b70664da259cffd98986a73bf0115cc90))
* update dependency npgsql to 8.0.6 ([#2599](https://github.com/GoogleCloudPlatform/pgadapter/issues/2599)) ([3dd7b31](https://github.com/GoogleCloudPlatform/pgadapter/commit/3dd7b31240f22c4d376f0cb88c4f86042e606cc2))
* update dependency nunit.analyzers to 4.4.0 ([#2601](https://github.com/GoogleCloudPlatform/pgadapter/issues/2601)) ([23f66ba](https://github.com/GoogleCloudPlatform/pgadapter/commit/23f66bae588783fb8750813bb1ed88727979d5af))
* update dependency org.checkerframework:checker-qual to v3.48.3 ([#2582](https://github.com/GoogleCloudPlatform/pgadapter/issues/2582)) ([04dc2d9](https://github.com/GoogleCloudPlatform/pgadapter/commit/04dc2d96bac7c925f851b52d0ba9d4f0b2895bfb))
* update dependency org.hibernate.orm:hibernate-core to v6.6.3.final ([#2557](https://github.com/GoogleCloudPlatform/pgadapter/issues/2557)) ([ef5a965](https://github.com/GoogleCloudPlatform/pgadapter/commit/ef5a965faa75648bde6c4ca1468ec1764781b1f7))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.4.0 ([#2574](https://github.com/GoogleCloudPlatform/pgadapter/issues/2574)) ([c0f4582](https://github.com/GoogleCloudPlatform/pgadapter/commit/c0f458268ba72bf243176f41efacea97b44b10eb))
* update dependency org.testcontainers:testcontainers to v1.20.4 ([#2547](https://github.com/GoogleCloudPlatform/pgadapter/issues/2547)) ([b3fc7b2](https://github.com/GoogleCloudPlatform/pgadapter/commit/b3fc7b23061bc25270cd77c94089cf5bea9877a8))
* update dependency org.testcontainers:testcontainers-bom to v1.20.4 ([#2566](https://github.com/GoogleCloudPlatform/pgadapter/issues/2566)) ([b0348d2](https://github.com/GoogleCloudPlatform/pgadapter/commit/b0348d2034f71085cfac8412f2faa9838c9b87b5))
* update dependency typescript to v5.7.2 ([#2575](https://github.com/GoogleCloudPlatform/pgadapter/issues/2575)) ([c01aa47](https://github.com/GoogleCloudPlatform/pgadapter/commit/c01aa47f2b01e250b98c9a5c3e6b43b6c6457080))
* update golang docker tag to v1.23.4 ([#2590](https://github.com/GoogleCloudPlatform/pgadapter/issues/2590)) ([779977d](https://github.com/GoogleCloudPlatform/pgadapter/commit/779977d6dcc821c3a13e38026b73e2cc936bada1))
* update module cloud.google.com/go/spanner to v1.73.0 ([#2535](https://github.com/GoogleCloudPlatform/pgadapter/issues/2535)) ([3877463](https://github.com/GoogleCloudPlatform/pgadapter/commit/3877463b60fc68fcd02a7fbe1593428258a8ca40))
* update module google.golang.org/api to v0.210.0 ([#2576](https://github.com/GoogleCloudPlatform/pgadapter/issues/2576)) ([3e92d9b](https://github.com/GoogleCloudPlatform/pgadapter/commit/3e92d9bee5b67d205dce22d29ca2e49cb5ae6e0a))
* update spring-boot.version to v3.4.0 ([#2602](https://github.com/GoogleCloudPlatform/pgadapter/issues/2602)) ([13644f1](https://github.com/GoogleCloudPlatform/pgadapter/commit/13644f174d3c29004ff0b9208a8cf2abb068e6e5))


### Documentation

* add R2DBC to the list of supported drivers ([#2585](https://github.com/GoogleCloudPlatform/pgadapter/issues/2585)) ([623f88c](https://github.com/GoogleCloudPlatform/pgadapter/commit/623f88c51b289b91493b30e1cabd977042325684))

## [0.41.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.40.0...v0.41.0) (2024-11-09)


### Features

* add option for end-to-end tracing ([#2504](https://github.com/GoogleCloudPlatform/pgadapter/issues/2504)) ([def1c13](https://github.com/GoogleCloudPlatform/pgadapter/commit/def1c13e6b5651907d87375393bce8bc9d3d5368))


### Bug Fixes

* empty username/password can cause NullPointerException in Liquibase ([#2521](https://github.com/GoogleCloudPlatform/pgadapter/issues/2521)) ([2841331](https://github.com/GoogleCloudPlatform/pgadapter/commit/28413310a2d47936764ff2230317913fc99a108e))
* JDBC getCatalogs did not work on the emulator ([#2522](https://github.com/GoogleCloudPlatform/pgadapter/issues/2522)) ([6d0af4f](https://github.com/GoogleCloudPlatform/pgadapter/commit/6d0af4fbc77ef7ea27f4d3661804be205f7fc065))


### Dependencies

* update dependency com.google.cloud.tools:jib-maven-plugin to v3.4.4 ([#2463](https://github.com/GoogleCloudPlatform/pgadapter/issues/2463)) ([4e3f0c9](https://github.com/GoogleCloudPlatform/pgadapter/commit/4e3f0c9569ff0eee19a56ce9a9ae51e77428cfb4))
* update dependency connectorx to v0.4.0 ([#2507](https://github.com/GoogleCloudPlatform/pgadapter/issues/2507)) ([9c23fcb](https://github.com/GoogleCloudPlatform/pgadapter/commit/9c23fcb23d11443a2876215868f3d70ef47ffc27))
* update dependency django to v5.1.3 ([#2508](https://github.com/GoogleCloudPlatform/pgadapter/issues/2508)) ([c8f0bd4](https://github.com/GoogleCloudPlatform/pgadapter/commit/c8f0bd46fceb82ee4418ae2660e1c151963fef41))
* update dependency go to v1.23.3 ([#2513](https://github.com/GoogleCloudPlatform/pgadapter/issues/2513)) ([85757d0](https://github.com/GoogleCloudPlatform/pgadapter/commit/85757d02a332f0f67df46ea90983475879f30740))
* update dependency google.auth to v2.36.0 ([#2512](https://github.com/GoogleCloudPlatform/pgadapter/issues/2512)) ([8324c72](https://github.com/GoogleCloudPlatform/pgadapter/commit/8324c7240117a2de5738100387cd245fe336e4f6))
* update dependency io.opentelemetry:opentelemetry-bom to v1.44.0 ([#2518](https://github.com/GoogleCloudPlatform/pgadapter/issues/2518)) ([b2e52f0](https://github.com/GoogleCloudPlatform/pgadapter/commit/b2e52f0407ec7db369faac01e6a75604a923b410))
* update dependency org.bouncycastle:bcpkix-jdk18on to v1.79 ([#2498](https://github.com/GoogleCloudPlatform/pgadapter/issues/2498)) ([efd06b6](https://github.com/GoogleCloudPlatform/pgadapter/commit/efd06b60fbceaf8246a1afbb447bb32f5c9a0eec))
* update dependency org.checkerframework:checker-qual to v3.48.2 ([#2506](https://github.com/GoogleCloudPlatform/pgadapter/issues/2506)) ([3ac7f94](https://github.com/GoogleCloudPlatform/pgadapter/commit/3ac7f9424f01a5187b63ca41b9efdc2d079ad115))
* update dependency org.liquibase:liquibase-maven-plugin to v4.30.0 ([#2509](https://github.com/GoogleCloudPlatform/pgadapter/issues/2509)) ([4841d5f](https://github.com/GoogleCloudPlatform/pgadapter/commit/4841d5fd84491f040d4b9e1cc5c7c11f02320c58))
* update dependency org.postgresql:r2dbc-postgresql to v1.0.7.release ([#2453](https://github.com/GoogleCloudPlatform/pgadapter/issues/2453)) ([5b093c0](https://github.com/GoogleCloudPlatform/pgadapter/commit/5b093c09365a12ac2c1d8a5efcf12b7ae68cb02e))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.3.5 ([#2485](https://github.com/GoogleCloudPlatform/pgadapter/issues/2485)) ([f90a344](https://github.com/GoogleCloudPlatform/pgadapter/commit/f90a344033b7bb3e08a66d3462e8a176c6d53f61))
* update dependency org.testcontainers:testcontainers to v1.20.3 ([#2477](https://github.com/GoogleCloudPlatform/pgadapter/issues/2477)) ([afa6148](https://github.com/GoogleCloudPlatform/pgadapter/commit/afa6148df387c97a86d34283321cfaa65705d2c0))
* update dependency org.testcontainers:testcontainers-bom to v1.20.3 ([#2478](https://github.com/GoogleCloudPlatform/pgadapter/issues/2478)) ([8d6f10f](https://github.com/GoogleCloudPlatform/pgadapter/commit/8d6f10f2a44f52ad4a62712697c101844ccf9728))
* update dependency testcontainers to v4 ([#2503](https://github.com/GoogleCloudPlatform/pgadapter/issues/2503)) ([e6d6c78](https://github.com/GoogleCloudPlatform/pgadapter/commit/e6d6c7860ba3d7c3cd261e5d85e255ffcdc66cdb))
* update eclipse-temurin docker tag to v23 ([#2331](https://github.com/GoogleCloudPlatform/pgadapter/issues/2331)) ([593cc55](https://github.com/GoogleCloudPlatform/pgadapter/commit/593cc551d608931c350436ae8e9b1e6f4fd97f32))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 92bc36f ([#2361](https://github.com/GoogleCloudPlatform/pgadapter/issues/2361)) ([c604486](https://github.com/GoogleCloudPlatform/pgadapter/commit/c604486172d4ac39e3b510c427163f4ffe579571))
* update golang docker tag to v1.23.3 ([#2515](https://github.com/GoogleCloudPlatform/pgadapter/issues/2515)) ([c271c35](https://github.com/GoogleCloudPlatform/pgadapter/commit/c271c35c7c6a7383297896976dd82d54af75ef1d))
* update module cloud.google.com/go/spanner to v1.71.0 ([#2505](https://github.com/GoogleCloudPlatform/pgadapter/issues/2505)) ([49fa824](https://github.com/GoogleCloudPlatform/pgadapter/commit/49fa824968ea26a66cc6b042eceb85e9e7ab5d33))
* update module cloud.google.com/go/spanner to v1.72.0 ([#2519](https://github.com/GoogleCloudPlatform/pgadapter/issues/2519)) ([e16bfea](https://github.com/GoogleCloudPlatform/pgadapter/commit/e16bfeab7cbe8894fa8c03e41b77d046f2ae4526))
* update module github.com/jackc/pgtype to v1.14.4 ([#2464](https://github.com/GoogleCloudPlatform/pgadapter/issues/2464)) ([7fb1078](https://github.com/GoogleCloudPlatform/pgadapter/commit/7fb107805285f8a4e140fbd6a89298639d8b3620))
* update module github.com/testcontainers/testcontainers-go to v0.34.0 ([#2468](https://github.com/GoogleCloudPlatform/pgadapter/issues/2468)) ([d9a1eba](https://github.com/GoogleCloudPlatform/pgadapter/commit/d9a1eba259f8e0a85b1deb8d3ea34423dacd3f58))
* update module github.com/testcontainers/testcontainers-go/modules/postgres to v0.34.0 ([#2469](https://github.com/GoogleCloudPlatform/pgadapter/issues/2469)) ([92bc36f](https://github.com/GoogleCloudPlatform/pgadapter/commit/92bc36f15266953f9cef5a72cebe1a262e8c4fa0))
* update module golang.org/x/oauth2 to v0.24.0 ([#2523](https://github.com/GoogleCloudPlatform/pgadapter/issues/2523)) ([8ad9b1b](https://github.com/GoogleCloudPlatform/pgadapter/commit/8ad9b1baeadb76f9b2a27a4824fb2490875c0475))
* update module google.golang.org/api to v0.203.0 ([#2479](https://github.com/GoogleCloudPlatform/pgadapter/issues/2479)) ([926bdb8](https://github.com/GoogleCloudPlatform/pgadapter/commit/926bdb85791b9f9b5ff594d771120b0e9b6106eb))
* update module google.golang.org/api to v0.204.0 ([#2501](https://github.com/GoogleCloudPlatform/pgadapter/issues/2501)) ([bbffc82](https://github.com/GoogleCloudPlatform/pgadapter/commit/bbffc82d5f4642e6ccdc97a5c976d963526738f6))
* update module google.golang.org/api to v0.205.0 ([#2514](https://github.com/GoogleCloudPlatform/pgadapter/issues/2514)) ([2698e9a](https://github.com/GoogleCloudPlatform/pgadapter/commit/2698e9a6db6cafb73cd9f0b43f6eb5571d4b397f))
* update spring-boot.version to v3.3.5 ([#2487](https://github.com/GoogleCloudPlatform/pgadapter/issues/2487)) ([8b5c408](https://github.com/GoogleCloudPlatform/pgadapter/commit/8b5c408e8e093391d8ff9231015b015c4fe59525))

## [0.40.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.39.0...v0.40.0) (2024-10-16)


### Features

* support DML auto-batching ([#2427](https://github.com/GoogleCloudPlatform/pgadapter/issues/2427)) ([08fc435](https://github.com/GoogleCloudPlatform/pgadapter/commit/08fc4351be8bdf9770f2ba441dfb96fe056203eb))
* support SHUTDOWN SQL command ([#2388](https://github.com/GoogleCloudPlatform/pgadapter/issues/2388)) ([42ff00a](https://github.com/GoogleCloudPlatform/pgadapter/commit/42ff00ac612abf76d8df30b1713eec9357e5aa73))


### Bug Fixes

* gracefully handle closed sockets and EOF ([#2374](https://github.com/GoogleCloudPlatform/pgadapter/issues/2374)) ([301ade7](https://github.com/GoogleCloudPlatform/pgadapter/commit/301ade798f7319250b8268f048f09ac50c525717)), closes [#2106](https://github.com/GoogleCloudPlatform/pgadapter/issues/2106)
* recognize GSSENCRequest messages ([#2370](https://github.com/GoogleCloudPlatform/pgadapter/issues/2370)) ([3bea010](https://github.com/GoogleCloudPlatform/pgadapter/commit/3bea0107c8eea0719bb391e974a48e00a4335df0))
* remove connection-id from metrics attributes ([#2384](https://github.com/GoogleCloudPlatform/pgadapter/issues/2384)) ([23cdc52](https://github.com/GoogleCloudPlatform/pgadapter/commit/23cdc521f2c50ad07908ac3b987075da4c0bd698)), closes [#2377](https://github.com/GoogleCloudPlatform/pgadapter/issues/2377)
* support \l and \d on psql 15 ([#2379](https://github.com/GoogleCloudPlatform/pgadapter/issues/2379)) ([3ee1a67](https://github.com/GoogleCloudPlatform/pgadapter/commit/3ee1a678ab82468f51ca727bb4dd7e367a7b5e42))


### Dependencies

* update dependency com.spotify.fmt:fmt-maven-plugin to v2.25 ([#2419](https://github.com/GoogleCloudPlatform/pgadapter/issues/2419)) ([800bf01](https://github.com/GoogleCloudPlatform/pgadapter/commit/800bf01776246646faba65c24260e514dfd6ec61))
* update dependency django to v5.1.2 ([#2425](https://github.com/GoogleCloudPlatform/pgadapter/issues/2425)) ([599c220](https://github.com/GoogleCloudPlatform/pgadapter/commit/599c220c811ac1d0498bf1aa22a5165bd014fe84))
* update dependency go to v1.23.2 ([#2404](https://github.com/GoogleCloudPlatform/pgadapter/issues/2404)) ([279408b](https://github.com/GoogleCloudPlatform/pgadapter/commit/279408b00a92a2db5489d114ba2b755388c41a57))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.8.3 ([#2393](https://github.com/GoogleCloudPlatform/pgadapter/issues/2393)) ([545bf7e](https://github.com/GoogleCloudPlatform/pgadapter/commit/545bf7e3e37f5718ca4c5602a906642c0a96559d))
* update dependency io.opentelemetry:opentelemetry-bom to v1.43.0 ([#2439](https://github.com/GoogleCloudPlatform/pgadapter/issues/2439)) ([fac47d5](https://github.com/GoogleCloudPlatform/pgadapter/commit/fac47d5686c746ebc53f244233ebd571eee10c6b))
* update dependency npgsql to 8.0.5 ([#2441](https://github.com/GoogleCloudPlatform/pgadapter/issues/2441)) ([3290c83](https://github.com/GoogleCloudPlatform/pgadapter/commit/3290c8302b4fef8adc28979f0214c5848579aaa0))
* update dependency org.apache.commons:commons-csv to v1.12.0 ([#2375](https://github.com/GoogleCloudPlatform/pgadapter/issues/2375)) ([81b50ec](https://github.com/GoogleCloudPlatform/pgadapter/commit/81b50ece5f0e8d832d6956bac0515d13fa5b1862))
* update dependency org.checkerframework:checker-qual to v3.48.0 ([#2412](https://github.com/GoogleCloudPlatform/pgadapter/issues/2412)) ([6737a87](https://github.com/GoogleCloudPlatform/pgadapter/commit/6737a8716be6081bcffdeee9a2c3590c202c7d91))
* update dependency org.checkerframework:checker-qual to v3.48.1 ([#2438](https://github.com/GoogleCloudPlatform/pgadapter/issues/2438)) ([048c365](https://github.com/GoogleCloudPlatform/pgadapter/commit/048c3652b6ee354c58cf20947cb65d80aa963370))
* update dependency org.postgresql:r2dbc-postgresql to v1.0.6.release ([#2424](https://github.com/GoogleCloudPlatform/pgadapter/issues/2424)) ([0865571](https://github.com/GoogleCloudPlatform/pgadapter/commit/0865571dde680277bb14bd162771b20f5da00ea0))
* update dependency org.testcontainers:testcontainers to v1.20.2 ([#2397](https://github.com/GoogleCloudPlatform/pgadapter/issues/2397)) ([eff0ee4](https://github.com/GoogleCloudPlatform/pgadapter/commit/eff0ee40ad8bad9e2e8729ddbe05b5992375c3e1))
* update dependency org.testcontainers:testcontainers-bom to v1.20.2 ([#2398](https://github.com/GoogleCloudPlatform/pgadapter/issues/2398)) ([8827410](https://github.com/GoogleCloudPlatform/pgadapter/commit/8827410684d2c337a946f16e8d0de0f8ddc63b55))
* update dependency psycopg to v3.2.3 ([#2389](https://github.com/GoogleCloudPlatform/pgadapter/issues/2389)) ([6c547cf](https://github.com/GoogleCloudPlatform/pgadapter/commit/6c547cf298518ed6f61ec12a0d6920089988d3d0))
* update dependency psycopg-binary to v3.2.3 ([#2390](https://github.com/GoogleCloudPlatform/pgadapter/issues/2390)) ([4fa32ff](https://github.com/GoogleCloudPlatform/pgadapter/commit/4fa32ffce5a3263acca3215b74fa8bd54e59c3f2))
* update dependency sqlalchemy to v2.0.36 ([#2449](https://github.com/GoogleCloudPlatform/pgadapter/issues/2449)) ([2326401](https://github.com/GoogleCloudPlatform/pgadapter/commit/2326401e2ba7ca7708565f9362e025f77a1c59b0))
* update dependency testcontainers to v4.8.2 ([#2442](https://github.com/GoogleCloudPlatform/pgadapter/issues/2442)) ([98c9f2b](https://github.com/GoogleCloudPlatform/pgadapter/commit/98c9f2b9d0b8d36b9b96273f95c661d51b280864))
* update dependency typescript to v5.6.3 ([#2428](https://github.com/GoogleCloudPlatform/pgadapter/issues/2428)) ([a4c3a97](https://github.com/GoogleCloudPlatform/pgadapter/commit/a4c3a97ba9829e3cf184ebcb516a3b0ca7daf80d))
* update golang docker tag to v1.23.2 ([#2406](https://github.com/GoogleCloudPlatform/pgadapter/issues/2406)) ([12f52c7](https://github.com/GoogleCloudPlatform/pgadapter/commit/12f52c7b019be1d096ad091d4cef87a976cc9eaa))
* update junixsocket.version to v2.10.1 ([#2366](https://github.com/GoogleCloudPlatform/pgadapter/issues/2366)) ([a06cd11](https://github.com/GoogleCloudPlatform/pgadapter/commit/a06cd1177a72a6ca937853290d8ef97755751689))
* update module cloud.google.com/go/spanner to v1.68.0 ([#2376](https://github.com/GoogleCloudPlatform/pgadapter/issues/2376)) ([c06a32c](https://github.com/GoogleCloudPlatform/pgadapter/commit/c06a32c32489f1855bd538f5073296a6331c0fe3))
* update module cloud.google.com/go/spanner to v1.69.0 ([#2417](https://github.com/GoogleCloudPlatform/pgadapter/issues/2417)) ([7ef276d](https://github.com/GoogleCloudPlatform/pgadapter/commit/7ef276d2f123c6c37fcaa4a010860e41fa1c394f))
* update module cloud.google.com/go/spanner to v1.70.0 ([#2443](https://github.com/GoogleCloudPlatform/pgadapter/issues/2443)) ([c360542](https://github.com/GoogleCloudPlatform/pgadapter/commit/c36054260d99e886452ac9f9728636ea1057b066))
* update module google.golang.org/api to v0.199.0 ([#2378](https://github.com/GoogleCloudPlatform/pgadapter/issues/2378)) ([55d17bb](https://github.com/GoogleCloudPlatform/pgadapter/commit/55d17bb0db2dcdb22d808d303279482c51bd2fc9))
* update module google.golang.org/api to v0.200.0 ([#2440](https://github.com/GoogleCloudPlatform/pgadapter/issues/2440)) ([6f73943](https://github.com/GoogleCloudPlatform/pgadapter/commit/6f7394379b0bce3a6f26547becc5dfba341c537e))
* update module google.golang.org/api to v0.201.0 ([#2448](https://github.com/GoogleCloudPlatform/pgadapter/issues/2448)) ([97c2c19](https://github.com/GoogleCloudPlatform/pgadapter/commit/97c2c19c89eb6b022c3e87b6c467123ae351c9bc))
* update opentelemetry.exporter.version to v0.32.0 ([#2369](https://github.com/GoogleCloudPlatform/pgadapter/issues/2369)) ([9787ca4](https://github.com/GoogleCloudPlatform/pgadapter/commit/9787ca4cd21573491b57df039a45c6fced0b0b61))
* update python docker tag to v3.13 ([#2423](https://github.com/GoogleCloudPlatform/pgadapter/issues/2423)) ([9d01d99](https://github.com/GoogleCloudPlatform/pgadapter/commit/9d01d9919355d9d1ee665d0bec52803d6737f244))


### Documentation

* add sample for R2DBC ([#2413](https://github.com/GoogleCloudPlatform/pgadapter/issues/2413)) ([83013a4](https://github.com/GoogleCloudPlatform/pgadapter/commit/83013a4e9517cec853dab9814f96e5ebb1c13e6d))
* add sample for using Batch DML with Spring Data JPA ([#2357](https://github.com/GoogleCloudPlatform/pgadapter/issues/2357)) ([65d82d8](https://github.com/GoogleCloudPlatform/pgadapter/commit/65d82d8e1ffcc57a5dc3b2ffc043194e174c4a6b))

## [0.39.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.38.0...v0.39.0) (2024-09-21)


### Features

* add session variable for batch_dml_update_count ([#2356](https://github.com/GoogleCloudPlatform/pgadapter/issues/2356)) ([345bd4d](https://github.com/GoogleCloudPlatform/pgadapter/commit/345bd4d15478acb27d80003bfb65028a4dd719d5))


### Dependencies

* update dependency @types/node to v22 ([#2221](https://github.com/GoogleCloudPlatform/pgadapter/issues/2221)) ([4a8e167](https://github.com/GoogleCloudPlatform/pgadapter/commit/4a8e167c851d290d3028a3880d03da14058224f5))
* update dependency google.auth to v2.35.0 ([#2347](https://github.com/GoogleCloudPlatform/pgadapter/issues/2347)) ([abe4e24](https://github.com/GoogleCloudPlatform/pgadapter/commit/abe4e242a7ae5b00209056d650eb934f6eab9546))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.3.4 ([#2334](https://github.com/GoogleCloudPlatform/pgadapter/issues/2334)) ([5632ffa](https://github.com/GoogleCloudPlatform/pgadapter/commit/5632ffad810cc36647376e35c8d477dc98b68acb))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.3.4 ([#2335](https://github.com/GoogleCloudPlatform/pgadapter/issues/2335)) ([f28b88f](https://github.com/GoogleCloudPlatform/pgadapter/commit/f28b88f8d9fc33d874bd3dab12a4f8904f4b49d2))
* update dependency pandas to v2.2.3 ([#2360](https://github.com/GoogleCloudPlatform/pgadapter/issues/2360)) ([b334628](https://github.com/GoogleCloudPlatform/pgadapter/commit/b334628f548c77ea09e59fa0ce2ccabe7c7c6978))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to c310ce8 ([#2307](https://github.com/GoogleCloudPlatform/pgadapter/issues/2307)) ([d5c5051](https://github.com/GoogleCloudPlatform/pgadapter/commit/d5c5051ec68be5a0a94995bbcb6c8a304201e0f4))
* update module github.com/docker/docker to v27.3.1+incompatible ([#2349](https://github.com/GoogleCloudPlatform/pgadapter/issues/2349)) ([9abe8d1](https://github.com/GoogleCloudPlatform/pgadapter/commit/9abe8d16dc3d84ef568bb907a30c624d7661234f))
* update module google.golang.org/api to v0.198.0 ([#2346](https://github.com/GoogleCloudPlatform/pgadapter/issues/2346)) ([d421108](https://github.com/GoogleCloudPlatform/pgadapter/commit/d4211082a3551f96365296458ece8a550eddac52))
* update spring-boot.version to v3.3.4 ([#2337](https://github.com/GoogleCloudPlatform/pgadapter/issues/2337)) ([6f1a517](https://github.com/GoogleCloudPlatform/pgadapter/commit/6f1a517454f78b416f1b9306e4c555789df03488))

## [0.38.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.37.0...v0.38.0) (2024-09-19)


### Features

* add sample for the Go migrate tool ([#2329](https://github.com/GoogleCloudPlatform/pgadapter/issues/2329)) ([d5bcdbf](https://github.com/GoogleCloudPlatform/pgadapter/commit/d5bcdbf237543073657adfcccee508adbb5aef47))
* register signal handlers for graceful shutdown ([#2079](https://github.com/GoogleCloudPlatform/pgadapter/issues/2079)) ([998161b](https://github.com/GoogleCloudPlatform/pgadapter/commit/998161b64e8500073514677c3b9f00b8c7a53455))


### Bug Fixes

* do not overwrite existing Docker config for Go wrapper ([#2251](https://github.com/GoogleCloudPlatform/pgadapter/issues/2251)) ([94e9684](https://github.com/GoogleCloudPlatform/pgadapter/commit/94e968467df838c4b64c58b593db9d0c8858578f))
* wait for all connections to close before stopping ([#2304](https://github.com/GoogleCloudPlatform/pgadapter/issues/2304)) ([5567b46](https://github.com/GoogleCloudPlatform/pgadapter/commit/5567b46e3b743f1821855e4b04c456ec599181ab))


### Dependencies

* remove go toolchain directives ([#2166](https://github.com/GoogleCloudPlatform/pgadapter/issues/2166)) ([8bafddb](https://github.com/GoogleCloudPlatform/pgadapter/commit/8bafddbdd219cf0e75a8cc15c4a91f17bc1def57))
* update alpine docker tag to v3.20.3 ([#2277](https://github.com/GoogleCloudPlatform/pgadapter/issues/2277)) ([506b61d](https://github.com/GoogleCloudPlatform/pgadapter/commit/506b61d81bcd63bf4ea85ca4345ca7ae937816e9))
* update dependency django to v5.1.1 ([#2256](https://github.com/GoogleCloudPlatform/pgadapter/issues/2256)) ([c332de4](https://github.com/GoogleCloudPlatform/pgadapter/commit/c332de4a784211249ae4220604f4152d9f449a91))
* update dependency io.opentelemetry:opentelemetry-bom to v1.42.1 ([#2276](https://github.com/GoogleCloudPlatform/pgadapter/issues/2276)) ([7409477](https://github.com/GoogleCloudPlatform/pgadapter/commit/7409477c4759fa179701a9026b38a18d0717384d))
* update dependency microsoft.net.test.sdk to 17.11.1 ([#2268](https://github.com/GoogleCloudPlatform/pgadapter/issues/2268)) ([1f22a9f](https://github.com/GoogleCloudPlatform/pgadapter/commit/1f22a9fab7eff42a78d9586fe851bb9b615e6383))
* update dependency net.java.dev.jna:jna to v5.15.0 ([#2312](https://github.com/GoogleCloudPlatform/pgadapter/issues/2312)) ([9aa4a00](https://github.com/GoogleCloudPlatform/pgadapter/commit/9aa4a008be2d4740377b2a5849bc843a2451677a))
* update dependency npgsql to 8.0.4 ([#2297](https://github.com/GoogleCloudPlatform/pgadapter/issues/2297)) ([fdc4b11](https://github.com/GoogleCloudPlatform/pgadapter/commit/fdc4b1105f6e429eb1211d7ddb0c7d56b0b41423))
* update dependency nunit to 4.2.2 ([#2250](https://github.com/GoogleCloudPlatform/pgadapter/issues/2250)) ([f48b1d1](https://github.com/GoogleCloudPlatform/pgadapter/commit/f48b1d1a2f55846c198c3ddbc59362e9acd27054))
* update dependency org.checkerframework:checker-qual to v3.47.0 ([#2266](https://github.com/GoogleCloudPlatform/pgadapter/issues/2266)) ([56599d5](https://github.com/GoogleCloudPlatform/pgadapter/commit/56599d51198e45a62b80ea1ebd4da0e8272972a0))
* update dependency org.hibernate.orm:hibernate-core to v6.6.1.final ([#2321](https://github.com/GoogleCloudPlatform/pgadapter/issues/2321)) ([d1bfa9b](https://github.com/GoogleCloudPlatform/pgadapter/commit/d1bfa9b30a9035806244f00954d8611ca1f11b8d))
* update dependency psycopg to v3.2.2 ([#2313](https://github.com/GoogleCloudPlatform/pgadapter/issues/2313)) ([c16cbe7](https://github.com/GoogleCloudPlatform/pgadapter/commit/c16cbe76ddd27fa53fb3c23e0bc323363824ff06))
* update dependency psycopg-binary to v3.2.2 ([#2314](https://github.com/GoogleCloudPlatform/pgadapter/issues/2314)) ([c1d0258](https://github.com/GoogleCloudPlatform/pgadapter/commit/c1d02583ce98252340d95d30e067f393e05e4406))
* update dependency pytz to v2024.2 ([#2299](https://github.com/GoogleCloudPlatform/pgadapter/issues/2299)) ([4d4594d](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d4594d1c3707d5d75ad6b6fff28981018566621))
* update dependency sqlalchemy to v1.4.54 ([#2272](https://github.com/GoogleCloudPlatform/pgadapter/issues/2272)) ([12d235a](https://github.com/GoogleCloudPlatform/pgadapter/commit/12d235aa2eae80b73e3e9fb9d7b92742f10aab8a))
* update dependency sqlalchemy to v2.0.34 ([#2259](https://github.com/GoogleCloudPlatform/pgadapter/issues/2259)) ([cf538cf](https://github.com/GoogleCloudPlatform/pgadapter/commit/cf538cf59f5aee2c3ed6e9a3cf83b5ec746b4aa8))
* update dependency sqlalchemy to v2.0.35 ([#2320](https://github.com/GoogleCloudPlatform/pgadapter/issues/2320)) ([a4dc926](https://github.com/GoogleCloudPlatform/pgadapter/commit/a4dc9268921fcb777e9fa31790f625f60ac26927))
* update dependency testcontainers to 3.10.0 ([#2258](https://github.com/GoogleCloudPlatform/pgadapter/issues/2258)) ([bb687ac](https://github.com/GoogleCloudPlatform/pgadapter/commit/bb687acb79c61f24a1a4f1a23471233a2dd60203))
* update dependency testcontainers to v4.8.1 ([#2255](https://github.com/GoogleCloudPlatform/pgadapter/issues/2255)) ([e65c983](https://github.com/GoogleCloudPlatform/pgadapter/commit/e65c983a37440d9a186091377203df341d248bf8))
* update dependency typescript to v5.6.2 ([#2287](https://github.com/GoogleCloudPlatform/pgadapter/issues/2287)) ([bb99dcf](https://github.com/GoogleCloudPlatform/pgadapter/commit/bb99dcfbc01db09e29e5533f2320e2781c9ec6fb))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 5a517d5 ([#2261](https://github.com/GoogleCloudPlatform/pgadapter/issues/2261)) ([c14b730](https://github.com/GoogleCloudPlatform/pgadapter/commit/c14b7300192fb4bbec6e8cdc8d19574046dace99))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 8e4420f ([#2262](https://github.com/GoogleCloudPlatform/pgadapter/issues/2262)) ([ca6ac9a](https://github.com/GoogleCloudPlatform/pgadapter/commit/ca6ac9a2e781adb59a5cb600f6302c143caae200))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 94e9684 ([#1967](https://github.com/GoogleCloudPlatform/pgadapter/issues/1967)) ([5a517d5](https://github.com/GoogleCloudPlatform/pgadapter/commit/5a517d5836d1e7ae2ae6ee7074eff08e8e14d8e5))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to c756559 ([#2274](https://github.com/GoogleCloudPlatform/pgadapter/issues/2274)) ([48ceab8](https://github.com/GoogleCloudPlatform/pgadapter/commit/48ceab878b5967809036096b544c11878f6f774d))
* update golang docker tag ([#2167](https://github.com/GoogleCloudPlatform/pgadapter/issues/2167)) ([086e59b](https://github.com/GoogleCloudPlatform/pgadapter/commit/086e59bdeb1b7b9116e4aa0a49c34d0b1d4ff764))
* update golang docker tag to v1.23.1 ([#2273](https://github.com/GoogleCloudPlatform/pgadapter/issues/2273)) ([8efb4eb](https://github.com/GoogleCloudPlatform/pgadapter/commit/8efb4ebcf2f19492ab58df32a5dd94086488824f))
* update module github.com/docker/docker to v27.2.0+incompatible ([#2238](https://github.com/GoogleCloudPlatform/pgadapter/issues/2238)) ([0411eea](https://github.com/GoogleCloudPlatform/pgadapter/commit/0411eea853bc7067b8157e2ccfa55b381b6ca286))
* update module github.com/docker/docker to v27.2.1+incompatible ([#2281](https://github.com/GoogleCloudPlatform/pgadapter/issues/2281)) ([f778b36](https://github.com/GoogleCloudPlatform/pgadapter/commit/f778b3660759c7af290f26021c2c71331d4e8899))
* update module github.com/jackc/pgx/v5 to v5.7.1 ([#2278](https://github.com/GoogleCloudPlatform/pgadapter/issues/2278)) ([203b427](https://github.com/GoogleCloudPlatform/pgadapter/commit/203b42762b701fb464f2fc99bf9273db0e8b878e))
* update module golang.org/x/oauth2 to v0.23.0 ([#2264](https://github.com/GoogleCloudPlatform/pgadapter/issues/2264)) ([31ba4b5](https://github.com/GoogleCloudPlatform/pgadapter/commit/31ba4b57cdb64a157091c382128ec9d751202b4a))
* update module google.golang.org/api to v0.195.0 ([#2243](https://github.com/GoogleCloudPlatform/pgadapter/issues/2243)) ([36b43b8](https://github.com/GoogleCloudPlatform/pgadapter/commit/36b43b8a1a52bea480d8c142a7a02f9233d218aa))
* update module google.golang.org/api to v0.196.0 ([#2260](https://github.com/GoogleCloudPlatform/pgadapter/issues/2260)) ([c820849](https://github.com/GoogleCloudPlatform/pgadapter/commit/c82084987eeba440a070bb44604377c4eac4470d))
* update module google.golang.org/api to v0.197.0 ([#2301](https://github.com/GoogleCloudPlatform/pgadapter/issues/2301)) ([62359ae](https://github.com/GoogleCloudPlatform/pgadapter/commit/62359ae59c1534b7c752e61ad216fc656c699ea8))
* update module gorm.io/gorm to v1.25.12 ([#2282](https://github.com/GoogleCloudPlatform/pgadapter/issues/2282)) ([218f57a](https://github.com/GoogleCloudPlatform/pgadapter/commit/218f57ac2921f72e27ec11aef09a8088e9902856))


### Documentation

* add insert-or-update sample for Sequelize ([#2253](https://github.com/GoogleCloudPlatform/pgadapter/issues/2253)) ([142288c](https://github.com/GoogleCloudPlatform/pgadapter/commit/142288cd96398169f9a908185ce2a699a9dd0f04))
* add insert-or-update sample for SQLAlchemy 2 ([#2254](https://github.com/GoogleCloudPlatform/pgadapter/issues/2254)) ([53f27e8](https://github.com/GoogleCloudPlatform/pgadapter/commit/53f27e8fc1f2825088d0dfca42000276f42c5c0c))
* add sample for insert-or-update for Knex.js ([#2252](https://github.com/GoogleCloudPlatform/pgadapter/issues/2252)) ([aca89cb](https://github.com/GoogleCloudPlatform/pgadapter/commit/aca89cb013f5e130bb70dfaa7cec517788f01b2b))
* add sample for using OnConflict in gorm ([#2247](https://github.com/GoogleCloudPlatform/pgadapter/issues/2247)) ([1f0c25f](https://github.com/GoogleCloudPlatform/pgadapter/commit/1f0c25f45cff994f424f567f5ecb38971f10f4e2))
* run Spring Data JPA sample on the Emulator ([#2245](https://github.com/GoogleCloudPlatform/pgadapter/issues/2245)) ([6ef07b4](https://github.com/GoogleCloudPlatform/pgadapter/commit/6ef07b40248ee6b03d5c6328d60ba5d94134765b))

## [0.37.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.36.1...v0.37.0) (2024-08-27)


### Features

* add option for logging gRPC messages ([#2230](https://github.com/GoogleCloudPlatform/pgadapter/issues/2230)) ([17c620d](https://github.com/GoogleCloudPlatform/pgadapter/commit/17c620d798bdbf46960d73d0589865534367cca6))
* add option for partitioned COPY TO STDOUT ([#2227](https://github.com/GoogleCloudPlatform/pgadapter/issues/2227)) ([b320eff](https://github.com/GoogleCloudPlatform/pgadapter/commit/b320eff2ab0c97fbc517c5fbfb617f784829888c))
* support max_commit_delay for COPY ([#2147](https://github.com/GoogleCloudPlatform/pgadapter/issues/2147)) ([a3df306](https://github.com/GoogleCloudPlatform/pgadapter/commit/a3df306c99c7cf6e6800a0e728d3d21d2637ea39))


### Bug Fixes

* add translations for unsupported statements for Liquibase ([#2211](https://github.com/GoogleCloudPlatform/pgadapter/issues/2211)) ([615d489](https://github.com/GoogleCloudPlatform/pgadapter/commit/615d489eca2fd7bb37e618b5a266ff882ad58623)), closes [#2187](https://github.com/GoogleCloudPlatform/pgadapter/issues/2187)


### Dependencies

* exclude OpenTelemetry incubator API ([#2154](https://github.com/GoogleCloudPlatform/pgadapter/issues/2154)) ([73df33e](https://github.com/GoogleCloudPlatform/pgadapter/commit/73df33e483d1cd242d7742fceea383411b78c9b4))
* update alpine docker tag to v3.20.2 ([#2099](https://github.com/GoogleCloudPlatform/pgadapter/issues/2099)) ([ce8f49c](https://github.com/GoogleCloudPlatform/pgadapter/commit/ce8f49ceb1e7f69154c58743e394dd30c42b65b6))
* update dependency com.spotify.fmt:fmt-maven-plugin to v2.24 ([#2216](https://github.com/GoogleCloudPlatform/pgadapter/issues/2216)) ([ad226bc](https://github.com/GoogleCloudPlatform/pgadapter/commit/ad226bcc323d497a2a42a09d12311d33178005a0))
* update dependency django to v5.1 ([#2171](https://github.com/GoogleCloudPlatform/pgadapter/issues/2171)) ([491b0bb](https://github.com/GoogleCloudPlatform/pgadapter/commit/491b0bb0c53ad54c998421ce35ed34b9d6370b97))
* update dependency google.auth to v2.34.0 ([#2198](https://github.com/GoogleCloudPlatform/pgadapter/issues/2198)) ([aab70da](https://github.com/GoogleCloudPlatform/pgadapter/commit/aab70dafb3b435c87b72b4b9f4260905e2e78a07))
* update dependency gunicorn to v23 ([#2222](https://github.com/GoogleCloudPlatform/pgadapter/issues/2222)) ([5f5972c](https://github.com/GoogleCloudPlatform/pgadapter/commit/5f5972ccbda442291cb26a80d7dbd9768db95e0d))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.8.2 ([#2116](https://github.com/GoogleCloudPlatform/pgadapter/issues/2116)) ([89f2002](https://github.com/GoogleCloudPlatform/pgadapter/commit/89f2002d02de3e7d48c0413d4f7ba0f436d36ccf))
* update dependency io.opentelemetry:opentelemetry-bom to v1.41.0 ([#2199](https://github.com/GoogleCloudPlatform/pgadapter/issues/2199)) ([e3904cf](https://github.com/GoogleCloudPlatform/pgadapter/commit/e3904cf58f554c783a766bbafe146cb51a71092a))
* update dependency microsoft.net.test.sdk to v17.11.0 ([#2218](https://github.com/GoogleCloudPlatform/pgadapter/issues/2218)) ([afbb07b](https://github.com/GoogleCloudPlatform/pgadapter/commit/afbb07b656d199e732190a192b5861c3283d89bf))
* update dependency nunit to v4.2.0 ([#2219](https://github.com/GoogleCloudPlatform/pgadapter/issues/2219)) ([a0ab332](https://github.com/GoogleCloudPlatform/pgadapter/commit/a0ab3327cbcad2d683c146aaf98e79e7e748fdcb))
* update dependency nunit to v4.2.1 ([#2225](https://github.com/GoogleCloudPlatform/pgadapter/issues/2225)) ([f44b4fa](https://github.com/GoogleCloudPlatform/pgadapter/commit/f44b4fa22cf25c94655b3b9e903e38a4db79cdc7))
* update dependency nunit.analyzers to v4.3.0 ([#2200](https://github.com/GoogleCloudPlatform/pgadapter/issues/2200)) ([1463656](https://github.com/GoogleCloudPlatform/pgadapter/commit/1463656515e6d78415058d3811a346bd659beb24))
* update dependency nunit3testadapter to v4.6.0 ([#2117](https://github.com/GoogleCloudPlatform/pgadapter/issues/2117)) ([ea6bb5e](https://github.com/GoogleCloudPlatform/pgadapter/commit/ea6bb5e84be36a5785891670363786f68df3c802))
* update dependency org.postgresql:postgresql to v42.7.4 ([#2212](https://github.com/GoogleCloudPlatform/pgadapter/issues/2212)) ([5b66658](https://github.com/GoogleCloudPlatform/pgadapter/commit/5b6665873960fa09d9ba15e5b0f5a2713b73d935))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.3.2 ([#2090](https://github.com/GoogleCloudPlatform/pgadapter/issues/2090)) ([3315c45](https://github.com/GoogleCloudPlatform/pgadapter/commit/3315c45811ab60dc99add69780a1b28f4c955a31))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.3.3 ([#2213](https://github.com/GoogleCloudPlatform/pgadapter/issues/2213)) ([11a158c](https://github.com/GoogleCloudPlatform/pgadapter/commit/11a158ca38dc483cc1a5544fe37a88a6df9dc1ba))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.3.2 ([#2091](https://github.com/GoogleCloudPlatform/pgadapter/issues/2091)) ([355cf8a](https://github.com/GoogleCloudPlatform/pgadapter/commit/355cf8a27fbd15f1fca776bb8fa4f00ea58eca33))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.3.3 ([#2214](https://github.com/GoogleCloudPlatform/pgadapter/issues/2214)) ([c49436a](https://github.com/GoogleCloudPlatform/pgadapter/commit/c49436af32e7d4a1b19fc88ee43d2fd43b140850))
* update dependency org.testcontainers:testcontainers to v1.20.0 ([#2086](https://github.com/GoogleCloudPlatform/pgadapter/issues/2086)) ([ed07e7e](https://github.com/GoogleCloudPlatform/pgadapter/commit/ed07e7e09d60a2c0b74aa54b5a7a40671b3dba2a))
* update dependency org.testcontainers:testcontainers to v1.20.1 ([#2140](https://github.com/GoogleCloudPlatform/pgadapter/issues/2140)) ([2899f00](https://github.com/GoogleCloudPlatform/pgadapter/commit/2899f00c5b1441944acead81aa60bf280a1f349c))
* update dependency org.testcontainers:testcontainers-bom to v1.20.0 ([#2088](https://github.com/GoogleCloudPlatform/pgadapter/issues/2088)) ([8aec4c6](https://github.com/GoogleCloudPlatform/pgadapter/commit/8aec4c6149cc4fa1ce3af05b85fd480f58eeea84))
* update dependency org.testcontainers:testcontainers-bom to v1.20.1 ([#2141](https://github.com/GoogleCloudPlatform/pgadapter/issues/2141)) ([35d616a](https://github.com/GoogleCloudPlatform/pgadapter/commit/35d616a35c07f6cec4911a44eafad4ef6245460b))
* update dependency psycopg to v3.2.1 ([#2075](https://github.com/GoogleCloudPlatform/pgadapter/issues/2075)) ([753a519](https://github.com/GoogleCloudPlatform/pgadapter/commit/753a519a285ef5cbeea25a4e01365cec1aea3fa3))
* update dependency psycopg-binary to v3.2.1 ([#2017](https://github.com/GoogleCloudPlatform/pgadapter/issues/2017)) ([49d4aba](https://github.com/GoogleCloudPlatform/pgadapter/commit/49d4aba8d5d82b11bdbd90751eac85f4815234ce))
* update dependency shyim/testcontainer to ^0.2.0 ([#2144](https://github.com/GoogleCloudPlatform/pgadapter/issues/2144)) ([b778ae0](https://github.com/GoogleCloudPlatform/pgadapter/commit/b778ae07126b57903a1a104695ccbc25bf1ce2e8))
* update dependency sqlalchemy to v1.4.53 ([#2125](https://github.com/GoogleCloudPlatform/pgadapter/issues/2125)) ([a36f0d7](https://github.com/GoogleCloudPlatform/pgadapter/commit/a36f0d7b0687c86f39b2634b826eaf58a3b38717))
* update dependency sqlalchemy to v2.0.32 ([#2223](https://github.com/GoogleCloudPlatform/pgadapter/issues/2223)) ([a4b4668](https://github.com/GoogleCloudPlatform/pgadapter/commit/a4b4668cddf482905a8d625ae890dfe6052002c6))
* update dependency testcontainers to v4.8.0 ([#2201](https://github.com/GoogleCloudPlatform/pgadapter/issues/2201)) ([1d6c5d7](https://github.com/GoogleCloudPlatform/pgadapter/commit/1d6c5d7fc704d5cc6eff844771935d0083a1e7b9))
* update dependency typescript to v5.5.4 ([#2100](https://github.com/GoogleCloudPlatform/pgadapter/issues/2100)) ([47853cb](https://github.com/GoogleCloudPlatform/pgadapter/commit/47853cb7000bcf8b70d95d96ef34d25dbd648b62))
* update maven docker tag to v3.9.9 ([#2203](https://github.com/GoogleCloudPlatform/pgadapter/issues/2203)) ([3e3a3b2](https://github.com/GoogleCloudPlatform/pgadapter/commit/3e3a3b22c2fd7b8b468388b40a83e65051dd1de0))
* update module cloud.google.com/go/spanner to v1.65.0 ([#2143](https://github.com/GoogleCloudPlatform/pgadapter/issues/2143)) ([3f404e1](https://github.com/GoogleCloudPlatform/pgadapter/commit/3f404e1fe7ce20bc476bab7a07fe2cdb2d5f8df9))
* update module cloud.google.com/go/spanner to v1.65.0 ([#2156](https://github.com/GoogleCloudPlatform/pgadapter/issues/2156)) ([384455b](https://github.com/GoogleCloudPlatform/pgadapter/commit/384455be7b9be8039f03d7b77b4e39496f953d65))
* update module cloud.google.com/go/spanner to v1.67.0 ([#2157](https://github.com/GoogleCloudPlatform/pgadapter/issues/2157)) ([7de20bb](https://github.com/GoogleCloudPlatform/pgadapter/commit/7de20bbece920f3370835f5e0e09bedd86bffb18))
* update module github.com/docker/docker to v27.1.0+incompatible ([#2096](https://github.com/GoogleCloudPlatform/pgadapter/issues/2096)) ([91381b4](https://github.com/GoogleCloudPlatform/pgadapter/commit/91381b4c2b8cf26f1a608b6233fe9e8a83081ac1))
* update module github.com/docker/docker to v27.1.1+incompatible [security] ([#2163](https://github.com/GoogleCloudPlatform/pgadapter/issues/2163)) ([3c426e0](https://github.com/GoogleCloudPlatform/pgadapter/commit/3c426e017109ba26ee6a80bcd790ae05d85edf59))
* update module github.com/docker/docker to v27.1.2+incompatible ([#2197](https://github.com/GoogleCloudPlatform/pgadapter/issues/2197)) ([50adc72](https://github.com/GoogleCloudPlatform/pgadapter/commit/50adc72f8a42b646d100a5d1228988099704801d))
* update module github.com/testcontainers/testcontainers-go to v0.33.0 ([#2220](https://github.com/GoogleCloudPlatform/pgadapter/issues/2220)) ([4f07092](https://github.com/GoogleCloudPlatform/pgadapter/commit/4f0709233dc1906cc61044fdcd6fb4d247a5e6ad))
* update module golang.org/x/oauth2 to v0.22.0 ([#2145](https://github.com/GoogleCloudPlatform/pgadapter/issues/2145)) ([9a83aa7](https://github.com/GoogleCloudPlatform/pgadapter/commit/9a83aa790d767e3137236c49bfdb5c32375d0fdf))
* update module google.golang.org/api to v0.190.0 ([#2098](https://github.com/GoogleCloudPlatform/pgadapter/issues/2098)) ([ae8a261](https://github.com/GoogleCloudPlatform/pgadapter/commit/ae8a2612fc290f3935578d1c09984149db297450))
* update module google.golang.org/api to v0.194.0 ([#2202](https://github.com/GoogleCloudPlatform/pgadapter/issues/2202)) ([deacb95](https://github.com/GoogleCloudPlatform/pgadapter/commit/deacb95efd9b4b2b9629e19efbd0766b316ecb7d))
* update spring-boot.version to v3.3.2 ([#2095](https://github.com/GoogleCloudPlatform/pgadapter/issues/2095)) ([3d24954](https://github.com/GoogleCloudPlatform/pgadapter/commit/3d249545e446e1837b2e72205184f2cfe270339f))
* update spring-boot.version to v3.3.3 ([#2215](https://github.com/GoogleCloudPlatform/pgadapter/issues/2215)) ([2a7c52c](https://github.com/GoogleCloudPlatform/pgadapter/commit/2a7c52ca1f666414764578ff649e0e3496d0bf46))


### Documentation

* add sample for connectorx ([#2228](https://github.com/GoogleCloudPlatform/pgadapter/issues/2228)) ([99e1486](https://github.com/GoogleCloudPlatform/pgadapter/commit/99e14861a194715cd66021b83f6fcb149d2f968b))
* add sample for using Directed Reads ([#2153](https://github.com/GoogleCloudPlatform/pgadapter/issues/2153)) ([fa1e010](https://github.com/GoogleCloudPlatform/pgadapter/commit/fa1e0107d8ba8373c990e06cbfd7852deb94a47a))

## [0.36.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.36.0...v0.36.1) (2024-07-16)


### Dependencies

* update dependency com.fasterxml.jackson.core:jackson-databind to v2.17.2 ([#2045](https://github.com/GoogleCloudPlatform/pgadapter/issues/2045)) ([2834f07](https://github.com/GoogleCloudPlatform/pgadapter/commit/2834f073baf5ada265f347025787d3fa4f8fd9e5))
* update dependency django to v5.0.7 [security] ([#2066](https://github.com/GoogleCloudPlatform/pgadapter/issues/2066)) ([2f43b4b](https://github.com/GoogleCloudPlatform/pgadapter/commit/2f43b4b1891a1e89da465ebe83e3cff0cbedad65))
* update dependency google.auth to v2.32.0 ([#2054](https://github.com/GoogleCloudPlatform/pgadapter/issues/2054)) ([1aeaf7a](https://github.com/GoogleCloudPlatform/pgadapter/commit/1aeaf7aed4ce871ea41ad32f192d8679e4de5bc1))
* update dependency io.opentelemetry:opentelemetry-bom to v1.40.0 ([#2050](https://github.com/GoogleCloudPlatform/pgadapter/issues/2050)) ([1e65c70](https://github.com/GoogleCloudPlatform/pgadapter/commit/1e65c70176f0ef66aa4f4ba5c4f3d0c4eff429d6))
* update dependency psycopg to v3.2.1 ([#2016](https://github.com/GoogleCloudPlatform/pgadapter/issues/2016)) ([31cbabb](https://github.com/GoogleCloudPlatform/pgadapter/commit/31cbabbbbb3171eae35807dcbf875427f1ef5495))
* update dependency testcontainers to v4.7.2 ([#2074](https://github.com/GoogleCloudPlatform/pgadapter/issues/2074)) ([6ad1f81](https://github.com/GoogleCloudPlatform/pgadapter/commit/6ad1f81d215a74e56a233d46005b3b9cb3e67ff4))
* update junixsocket.version to v2.10.0 ([#2055](https://github.com/GoogleCloudPlatform/pgadapter/issues/2055)) ([dc0915b](https://github.com/GoogleCloudPlatform/pgadapter/commit/dc0915b7554baa55f647ac5310d6e924a03bfb36))
* update module github.com/testcontainers/testcontainers-go to v0.32.0 ([#2046](https://github.com/GoogleCloudPlatform/pgadapter/issues/2046)) ([64e2c43](https://github.com/GoogleCloudPlatform/pgadapter/commit/64e2c438dafb04688f80bcb5762aaeebc28c4b82))
* update module github.com/testcontainers/testcontainers-go/modules/postgres to v0.32.0 ([#2048](https://github.com/GoogleCloudPlatform/pgadapter/issues/2048)) ([c37206e](https://github.com/GoogleCloudPlatform/pgadapter/commit/c37206e596966eb562247c1ed3cae066e7c3b653))
* update module google.golang.org/api to v0.188.0 ([#2061](https://github.com/GoogleCloudPlatform/pgadapter/issues/2061)) ([a68e064](https://github.com/GoogleCloudPlatform/pgadapter/commit/a68e0644c84edb8364188eee96f4c986aa14b2c4))
* update module gorm.io/gorm to v1.25.11 ([#2067](https://github.com/GoogleCloudPlatform/pgadapter/issues/2067)) ([18ce032](https://github.com/GoogleCloudPlatform/pgadapter/commit/18ce032c89498f3fa2375a5d46b1f91f0744d35d))

## [0.36.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.35.0...v0.36.0) (2024-07-05)


### Features

* add Prisma as a well-known-client ([#1969](https://github.com/GoogleCloudPlatform/pgadapter/issues/1969)) ([8f68658](https://github.com/GoogleCloudPlatform/pgadapter/commit/8f68658fb9ceed1244b28c1348e2046a5229cfef))
* support PHP PDO ([#2004](https://github.com/GoogleCloudPlatform/pgadapter/issues/2004)) ([0a95c45](https://github.com/GoogleCloudPlatform/pgadapter/commit/0a95c45bcda9a92a4afb6088a25e8f24cf23b9f0))


### Bug Fixes

* correctly apply default client settings ([#1970](https://github.com/GoogleCloudPlatform/pgadapter/issues/1970)) ([a61aab6](https://github.com/GoogleCloudPlatform/pgadapter/commit/a61aab6f4dd23c185e8e14cda9bfa0a1709d6118))


### Performance Improvements

* use multiplexed sessions for read-only operations ([#2043](https://github.com/GoogleCloudPlatform/pgadapter/issues/2043)) ([40a2177](https://github.com/GoogleCloudPlatform/pgadapter/commit/40a2177c5f01df9d27f065caed1da331848e706b))


### Dependencies

* update alpine docker tag to v3.20.1 ([#1988](https://github.com/GoogleCloudPlatform/pgadapter/issues/1988)) ([78392e0](https://github.com/GoogleCloudPlatform/pgadapter/commit/78392e0e1774c4915b0357d0e70ceb34652d1ec5))
* update dependency go to v1.22.5 ([#2038](https://github.com/GoogleCloudPlatform/pgadapter/issues/2038)) ([635367a](https://github.com/GoogleCloudPlatform/pgadapter/commit/635367a9b67844f56d256779ddf44bb3c90a571c))
* update dependency google.auth to v2.31.0 ([#2025](https://github.com/GoogleCloudPlatform/pgadapter/issues/2025)) ([4a0882b](https://github.com/GoogleCloudPlatform/pgadapter/commit/4a0882b80485190c5eabbf83156c2c31fbe48ed1))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.7.7 ([#1991](https://github.com/GoogleCloudPlatform/pgadapter/issues/1991)) ([65041a1](https://github.com/GoogleCloudPlatform/pgadapter/commit/65041a1a7c57e074d79afb14407266e8c7f92cfc))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.8.0 ([#2009](https://github.com/GoogleCloudPlatform/pgadapter/issues/2009)) ([12ce23a](https://github.com/GoogleCloudPlatform/pgadapter/commit/12ce23aa26ee6bbc35308721e634fdbe0f4e010b))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.8.1 ([#2041](https://github.com/GoogleCloudPlatform/pgadapter/issues/2041)) ([cf9b48f](https://github.com/GoogleCloudPlatform/pgadapter/commit/cf9b48f4f2e060a0e9022f6444d93b7a98ead924))
* update dependency org.checkerframework:checker-qual to v3.45.0 ([#2027](https://github.com/GoogleCloudPlatform/pgadapter/issues/2027)) ([afa249a](https://github.com/GoogleCloudPlatform/pgadapter/commit/afa249a6e401b78aadca414967bbbbfec7c3861f))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.3.1 ([#1981](https://github.com/GoogleCloudPlatform/pgadapter/issues/1981)) ([601ef51](https://github.com/GoogleCloudPlatform/pgadapter/commit/601ef51bbb655532b1973eec9f3f5717d6424aae))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.3.1 ([#1982](https://github.com/GoogleCloudPlatform/pgadapter/issues/1982)) ([a62908b](https://github.com/GoogleCloudPlatform/pgadapter/commit/a62908b74512bb0e294e827cbee59bf79cc8b931))
* update dependency sqlalchemy to v2.0.31 ([#1973](https://github.com/GoogleCloudPlatform/pgadapter/issues/1973)) ([fa92c7c](https://github.com/GoogleCloudPlatform/pgadapter/commit/fa92c7ca43e050a17af1f004d820c4fc13aaf861))
* update dependency testcontainers to v4.6.0 ([#1985](https://github.com/GoogleCloudPlatform/pgadapter/issues/1985)) ([37a0a3e](https://github.com/GoogleCloudPlatform/pgadapter/commit/37a0a3e44d76fcdfecc42b1a962e8dcb45d70ce3))
* update dependency testcontainers to v4.7.0 ([#2013](https://github.com/GoogleCloudPlatform/pgadapter/issues/2013)) ([69faf54](https://github.com/GoogleCloudPlatform/pgadapter/commit/69faf547d1f9c68ec941bd4bd59158dbfbaac315))
* update dependency testcontainers to v4.7.1 ([#2029](https://github.com/GoogleCloudPlatform/pgadapter/issues/2029)) ([ee538e7](https://github.com/GoogleCloudPlatform/pgadapter/commit/ee538e70373bb0a8d347dab9403dabbc748983b0))
* update dependency typescript to v5.5.2 ([#1989](https://github.com/GoogleCloudPlatform/pgadapter/issues/1989)) ([1c3384b](https://github.com/GoogleCloudPlatform/pgadapter/commit/1c3384b97ea188a6d2c7d940a593e529669c86c6))
* update dependency typescript to v5.5.3 ([#2026](https://github.com/GoogleCloudPlatform/pgadapter/issues/2026)) ([03a19c0](https://github.com/GoogleCloudPlatform/pgadapter/commit/03a19c0d45323b22a10e52bb2427ea7ff5b9a7b0))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 6b6f887 ([#1919](https://github.com/GoogleCloudPlatform/pgadapter/issues/1919)) ([ebc6b9e](https://github.com/GoogleCloudPlatform/pgadapter/commit/ebc6b9ebc42ba7b94ae1edc7b69d81fef217f9e0))
* update golang docker tag to v1.22.5 ([#2039](https://github.com/GoogleCloudPlatform/pgadapter/issues/2039)) ([9ac4ab5](https://github.com/GoogleCloudPlatform/pgadapter/commit/9ac4ab5eea06718c44d3b4c2fb8c7dfbf6b74e78))
* update maven docker tag to v3.9.8 ([#2012](https://github.com/GoogleCloudPlatform/pgadapter/issues/2012)) ([dcb76bf](https://github.com/GoogleCloudPlatform/pgadapter/commit/dcb76bf633341780c2b97d6ddaad939129b89625))
* update module cloud.google.com/go/spanner to v1.64.0 ([#2019](https://github.com/GoogleCloudPlatform/pgadapter/issues/2019)) ([81a110e](https://github.com/GoogleCloudPlatform/pgadapter/commit/81a110e7f08abf7fd76a3998e2ff007efb7dfc28))
* update module google.golang.org/api to v0.185.0 ([#1972](https://github.com/GoogleCloudPlatform/pgadapter/issues/1972)) ([0a09880](https://github.com/GoogleCloudPlatform/pgadapter/commit/0a098809ac3aef1cce897a8dece4d8f5cfa05c08))
* update module google.golang.org/api to v0.186.0 ([#2007](https://github.com/GoogleCloudPlatform/pgadapter/issues/2007)) ([98b0da3](https://github.com/GoogleCloudPlatform/pgadapter/commit/98b0da3e7582b8db0705cd79cd8abcf935763778))
* update module google.golang.org/api to v0.187.0 ([#2028](https://github.com/GoogleCloudPlatform/pgadapter/issues/2028)) ([aa8bd12](https://github.com/GoogleCloudPlatform/pgadapter/commit/aa8bd128c2ab2d071a8f162481c7bad9281c8a9d))
* update opentelemetry.exporter.version to v0.30.0 ([#2015](https://github.com/GoogleCloudPlatform/pgadapter/issues/2015)) ([b5213ae](https://github.com/GoogleCloudPlatform/pgadapter/commit/b5213aec617b9df3c85a896af56562483bdeb131))
* update spring-boot.version to v3.3.1 ([#1984](https://github.com/GoogleCloudPlatform/pgadapter/issues/1984)) ([ec68e52](https://github.com/GoogleCloudPlatform/pgadapter/commit/ec68e52f4b0cd04db6ecdeff1c6b122e27460987))
* use exact psycopg version ([#2020](https://github.com/GoogleCloudPlatform/pgadapter/issues/2020)) ([1a894f0](https://github.com/GoogleCloudPlatform/pgadapter/commit/1a894f06fbc0dbde5a54eaa700e974c9d0967f95))


### Documentation

* clarify batching using npgsql ([#2022](https://github.com/GoogleCloudPlatform/pgadapter/issues/2022)) ([ec809d1](https://github.com/GoogleCloudPlatform/pgadapter/commit/ec809d1aa6867bae382be8b565ea65381e036cec))

## [0.35.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.34.0...v0.35.0) (2024-06-17)


### Features

* support RESET ALL for the Spanner connection ([#1904](https://github.com/GoogleCloudPlatform/pgadapter/issues/1904)) ([1056075](https://github.com/GoogleCloudPlatform/pgadapter/commit/105607572d790af689c13c0ebed1a7aa53b3d565))


### Dependencies

* update dependency testcontainers to v3.9.0 ([#1962](https://github.com/GoogleCloudPlatform/pgadapter/issues/1962)) ([70723b6](https://github.com/GoogleCloudPlatform/pgadapter/commit/70723b636022dbed5bda0e4e6b6c82b89f653ea1))
* update module google.golang.org/api to v0.184.0 ([#1959](https://github.com/GoogleCloudPlatform/pgadapter/issues/1959)) ([5b883e4](https://github.com/GoogleCloudPlatform/pgadapter/commit/5b883e445c8a93a1bae6b40607163ba05f350cca))
* update module gorm.io/datatypes to v1.2.1 ([#1952](https://github.com/GoogleCloudPlatform/pgadapter/issues/1952)) ([2ce76e9](https://github.com/GoogleCloudPlatform/pgadapter/commit/2ce76e92ab4441fcbade6d7878118c5086c8b878))
* update module gorm.io/driver/postgres to v1.5.8 ([#1950](https://github.com/GoogleCloudPlatform/pgadapter/issues/1950)) ([ab31da1](https://github.com/GoogleCloudPlatform/pgadapter/commit/ab31da10238fc42e1e81f66d988c42e186c3b0ce))
* update module gorm.io/driver/postgres to v1.5.9 ([#1951](https://github.com/GoogleCloudPlatform/pgadapter/issues/1951)) ([86d1498](https://github.com/GoogleCloudPlatform/pgadapter/commit/86d1498088bccbddcc9be8fbe9f76be2ce1f939d))


### Documentation

* add sample for PHP PDO ([#1945](https://github.com/GoogleCloudPlatform/pgadapter/issues/1945)) ([7844869](https://github.com/GoogleCloudPlatform/pgadapter/commit/78448690198b7f69e4e45bac4d5bd36f4d0405a3))
* enable pooling for dotnet samples ([#1941](https://github.com/GoogleCloudPlatform/pgadapter/issues/1941)) ([b67b03d](https://github.com/GoogleCloudPlatform/pgadapter/commit/b67b03d4f05a48193c600c541683d3f716f62916))
* update Sequelize tests and sample ([#1949](https://github.com/GoogleCloudPlatform/pgadapter/issues/1949)) ([5342ff8](https://github.com/GoogleCloudPlatform/pgadapter/commit/5342ff80fd3f248d64a6025f3a6dbd77ba773e37))

## [0.34.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.33.2...v0.34.0) (2024-06-07)


### Features

* support DISCARD statements ([#1863](https://github.com/GoogleCloudPlatform/pgadapter/issues/1863)) ([8bdc569](https://github.com/GoogleCloudPlatform/pgadapter/commit/8bdc5695ee271d6ea8e5f3f8fc9bc9a68fb64ffa))


### Dependencies

* downgrade Liquibase version and enable Emulator tests ([#1882](https://github.com/GoogleCloudPlatform/pgadapter/issues/1882)) ([c466cd3](https://github.com/GoogleCloudPlatform/pgadapter/commit/c466cd38da603c5f8eda8284d0c6cc9af8cfef51))
* update alpine docker tag ([#1844](https://github.com/GoogleCloudPlatform/pgadapter/issues/1844)) ([6f5489d](https://github.com/GoogleCloudPlatform/pgadapter/commit/6f5489dabe65b2bc46167174f33d80c11617d76c))
* update dependency com.google.auto.value:auto-value-annotations to v1.11.0 ([#1920](https://github.com/GoogleCloudPlatform/pgadapter/issues/1920)) ([a541ed7](https://github.com/GoogleCloudPlatform/pgadapter/commit/a541ed7a57ac535530093ce7ca823ceda7d92f95))
* update dependency com.google.cloud.tools:jib-maven-plugin to v3.4.3 ([#1906](https://github.com/GoogleCloudPlatform/pgadapter/issues/1906)) ([079bd57](https://github.com/GoogleCloudPlatform/pgadapter/commit/079bd579bb6fc83e0df1753d576a28c0930d0370))
* update dependency com.google.googlejavaformat:google-java-format to v1.22.0 ([#1894](https://github.com/GoogleCloudPlatform/pgadapter/issues/1894)) ([3e6b8bb](https://github.com/GoogleCloudPlatform/pgadapter/commit/3e6b8bbb321847cd1721401f9628018b7253c4f0))
* update dependency com.spotify.fmt:fmt-maven-plugin to v2.23 ([#1832](https://github.com/GoogleCloudPlatform/pgadapter/issues/1832)) ([b6b3677](https://github.com/GoogleCloudPlatform/pgadapter/commit/b6b3677ddf3d536c6ffaa1146a22a5d507b20b40))
* update dependency commons-cli:commons-cli to v1.8.0 ([#1858](https://github.com/GoogleCloudPlatform/pgadapter/issues/1858)) ([97eb752](https://github.com/GoogleCloudPlatform/pgadapter/commit/97eb752c6aedab65089120ddafe9449911466f05))
* update dependency coverlet.collector to v6.0.2 ([#1890](https://github.com/GoogleCloudPlatform/pgadapter/issues/1890)) ([59091ba](https://github.com/GoogleCloudPlatform/pgadapter/commit/59091ba24724c9da0071f2b2e56e91e82d919855))
* update dependency go to v1.22.4 ([#1931](https://github.com/GoogleCloudPlatform/pgadapter/issues/1931)) ([1938f37](https://github.com/GoogleCloudPlatform/pgadapter/commit/1938f3736fe93b02ffb21163416b73b975227389))
* update dependency google.auth to v2.30.0 ([#1938](https://github.com/GoogleCloudPlatform/pgadapter/issues/1938)) ([2bc1098](https://github.com/GoogleCloudPlatform/pgadapter/commit/2bc109813773811047d6fea1ebbda8533bab828e))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.7.6 ([#1930](https://github.com/GoogleCloudPlatform/pgadapter/issues/1930)) ([0058b62](https://github.com/GoogleCloudPlatform/pgadapter/commit/0058b621be8f33ca1e9dcbdf900627b60a333e88))
* update dependency io.opentelemetry:opentelemetry-bom to v1.39.0 ([#1939](https://github.com/GoogleCloudPlatform/pgadapter/issues/1939)) ([f0b7e55](https://github.com/GoogleCloudPlatform/pgadapter/commit/f0b7e5587fcc429fc33e54f6ce94c28a3b97e2ef))
* update dependency nunit.analyzers to v3.10.0 ([#1896](https://github.com/GoogleCloudPlatform/pgadapter/issues/1896)) ([2bd5a3a](https://github.com/GoogleCloudPlatform/pgadapter/commit/2bd5a3afaa26cf4dc40d06fdc822bd351241692d))
* update dependency nunit.analyzers to v4 ([#1916](https://github.com/GoogleCloudPlatform/pgadapter/issues/1916)) ([66ad7b2](https://github.com/GoogleCloudPlatform/pgadapter/commit/66ad7b2399aa099cd2ccc3b5eaaa58b1d7090de4))
* update dependency org.checkerframework:checker-qual to v3.44.0 ([#1924](https://github.com/GoogleCloudPlatform/pgadapter/issues/1924)) ([36b0d7c](https://github.com/GoogleCloudPlatform/pgadapter/commit/36b0d7cd025c9e34e7fa4ac84eca0319b95d2f31))
* update dependency org.jetbrains.kotlin:kotlin-stdlib-jdk8 to v2 ([#1815](https://github.com/GoogleCloudPlatform/pgadapter/issues/1815)) ([c90f221](https://github.com/GoogleCloudPlatform/pgadapter/commit/c90f221d061ab1eefa7024d77828f07fa6055ad7))
* update dependency org.springframework.boot:spring-boot-dependencies to v3.3.0 ([#1848](https://github.com/GoogleCloudPlatform/pgadapter/issues/1848)) ([ef04d3b](https://github.com/GoogleCloudPlatform/pgadapter/commit/ef04d3b56a37e13dce746f5dda7284f09b7dc5de))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.3.0 ([#1849](https://github.com/GoogleCloudPlatform/pgadapter/issues/1849)) ([b3bae1b](https://github.com/GoogleCloudPlatform/pgadapter/commit/b3bae1b582e319d8563596d87abcbfadcfa5c838))
* update dependency org.testcontainers:testcontainers to v1.19.8 ([#1891](https://github.com/GoogleCloudPlatform/pgadapter/issues/1891)) ([9b37de3](https://github.com/GoogleCloudPlatform/pgadapter/commit/9b37de3e435d76fb245d7f7d85a2ba36273c3d51))
* update dependency requests to &lt;2.32.3 ([#1818](https://github.com/GoogleCloudPlatform/pgadapter/issues/1818)) ([68db6cb](https://github.com/GoogleCloudPlatform/pgadapter/commit/68db6cb4b9aaaf6b6c6a9f1f080894b9d1eda3c9))
* update dependency requests to v2.32.3 ([#1905](https://github.com/GoogleCloudPlatform/pgadapter/issues/1905)) ([42178b4](https://github.com/GoogleCloudPlatform/pgadapter/commit/42178b4a174e1f0c90357bbe549d5e669656b648))
* update dependency testcontainers to v4.5.0 ([#1869](https://github.com/GoogleCloudPlatform/pgadapter/issues/1869)) ([cac69d1](https://github.com/GoogleCloudPlatform/pgadapter/commit/cac69d11e4d726ebd3ba001f3ae6142a17281516))
* update dependency testcontainers to v4.5.1 ([#1898](https://github.com/GoogleCloudPlatform/pgadapter/issues/1898)) ([f1fc660](https://github.com/GoogleCloudPlatform/pgadapter/commit/f1fc660ecf45fcba260fc77da53dd36ff314fdc5))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to 42178b4 ([#1864](https://github.com/GoogleCloudPlatform/pgadapter/issues/1864)) ([218a43e](https://github.com/GoogleCloudPlatform/pgadapter/commit/218a43edfd66ccd3c448ab00036c970f862ed53f))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to ef04d3b ([#1840](https://github.com/GoogleCloudPlatform/pgadapter/issues/1840)) ([a305a6b](https://github.com/GoogleCloudPlatform/pgadapter/commit/a305a6b2632e7a2bd6439f0eede4450c9711adb7))
* update Go latency comparison Docker image ([#1918](https://github.com/GoogleCloudPlatform/pgadapter/issues/1918)) ([6615fbf](https://github.com/GoogleCloudPlatform/pgadapter/commit/6615fbf62624f41d54989c8058d21374e1b395c1))
* update golang docker tag to v1.22.4 ([#1932](https://github.com/GoogleCloudPlatform/pgadapter/issues/1932)) ([cf942a5](https://github.com/GoogleCloudPlatform/pgadapter/commit/cf942a58fc6a3df6c367ec66e31a139a7fbd5792))
* update maven docker tag to v3.9.7 ([#1895](https://github.com/GoogleCloudPlatform/pgadapter/issues/1895)) ([b1d75ca](https://github.com/GoogleCloudPlatform/pgadapter/commit/b1d75cab1da5c4f6ed2efc19cd08a65582c0c13f))
* update module cloud.google.com/go/spanner to v1.63.0 ([#1862](https://github.com/GoogleCloudPlatform/pgadapter/issues/1862)) ([a40a88e](https://github.com/GoogleCloudPlatform/pgadapter/commit/a40a88e5aafd00010a38945b1436917ecbb0d7ba))
* update module github.com/docker/docker to v24.0.9+incompatible [security] ([#1889](https://github.com/GoogleCloudPlatform/pgadapter/issues/1889)) ([4c435c0](https://github.com/GoogleCloudPlatform/pgadapter/commit/4c435c0a03e11cd1c743dbd7c56413237e4b13ee))
* update module github.com/docker/docker to v26 ([#1921](https://github.com/GoogleCloudPlatform/pgadapter/issues/1921)) ([78eaf85](https://github.com/GoogleCloudPlatform/pgadapter/commit/78eaf857f44efdf63b0717231ac64328d3467a87))
* update module github.com/docker/docker to v26.1.4+incompatible ([#1935](https://github.com/GoogleCloudPlatform/pgadapter/issues/1935)) ([db85f37](https://github.com/GoogleCloudPlatform/pgadapter/commit/db85f377bad85cf37aea2ff99d00dc600cec96c2))
* update module github.com/jackc/pgx/v5 to v5.6.0 ([#1870](https://github.com/GoogleCloudPlatform/pgadapter/issues/1870)) ([5fd62de](https://github.com/GoogleCloudPlatform/pgadapter/commit/5fd62debcae24ae6ce0a8798304c6b679b260d4b))
* update module github.com/jackc/pgx/v5 to v5.6.0 ([#1899](https://github.com/GoogleCloudPlatform/pgadapter/issues/1899)) ([34d6eb3](https://github.com/GoogleCloudPlatform/pgadapter/commit/34d6eb3ef36b6e9386268ef873f8a18a1d3114f4))
* update module github.com/testcontainers/testcontainers-go to v0.31.0 ([#1912](https://github.com/GoogleCloudPlatform/pgadapter/issues/1912)) ([e0867d6](https://github.com/GoogleCloudPlatform/pgadapter/commit/e0867d61d86e2c07690469cd30751620f6627b02))
* update module golang.org/x/oauth2 to v0.21.0 ([#1928](https://github.com/GoogleCloudPlatform/pgadapter/issues/1928)) ([0395f05](https://github.com/GoogleCloudPlatform/pgadapter/commit/0395f054ed9d02ace35d2e44a87e2244fd5821e8))
* update module google.golang.org/api to v0.182.0 ([#1914](https://github.com/GoogleCloudPlatform/pgadapter/issues/1914)) ([579c239](https://github.com/GoogleCloudPlatform/pgadapter/commit/579c239d7fa65b65c7c0f03431257f4de2ab0f8c))
* update module google.golang.org/api to v0.183.0 ([#1933](https://github.com/GoogleCloudPlatform/pgadapter/issues/1933)) ([4dbd44d](https://github.com/GoogleCloudPlatform/pgadapter/commit/4dbd44d593e26de90bb51b12dc5d09403cde81d8))
* update spring-boot.version to v3.3.0 ([#1851](https://github.com/GoogleCloudPlatform/pgadapter/issues/1851)) ([f789874](https://github.com/GoogleCloudPlatform/pgadapter/commit/f789874a71522391d80c414ebf1197c35767a793))


### Documentation

* add snippets for getting started guide ([#1600](https://github.com/GoogleCloudPlatform/pgadapter/issues/1600)) ([ee187eb](https://github.com/GoogleCloudPlatform/pgadapter/commit/ee187eb42d36605810d4f860bb71f10daf76d517))

## [0.33.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.33.1...v0.33.2) (2024-05-22)


### Bug Fixes

* connection should be idle after failed commit ([#1837](https://github.com/GoogleCloudPlatform/pgadapter/issues/1837)) ([65e4dd4](https://github.com/GoogleCloudPlatform/pgadapter/commit/65e4dd4a30f9f1b91f4ff8c28730e1d4a0318dfd)), closes [#1836](https://github.com/GoogleCloudPlatform/pgadapter/issues/1836)


### Dependencies

* update dependency django to v5.0.6 ([#1689](https://github.com/GoogleCloudPlatform/pgadapter/issues/1689)) ([3bc68de](https://github.com/GoogleCloudPlatform/pgadapter/commit/3bc68de0aea1843b666580e1f4ff23aff8bef66a))
* update dependency go to v1.22.3 ([#1749](https://github.com/GoogleCloudPlatform/pgadapter/issues/1749)) ([3aa417d](https://github.com/GoogleCloudPlatform/pgadapter/commit/3aa417d6d15807c1675f78e02238a3d16a040052))
* update dependency google.auth to v2.29.0 ([#1793](https://github.com/GoogleCloudPlatform/pgadapter/issues/1793)) ([bcae7cd](https://github.com/GoogleCloudPlatform/pgadapter/commit/bcae7cdd82c811317e17135c49efe3ea15dd29d8))
* update dependency io.opentelemetry:opentelemetry-bom to v1.38.0 ([#1833](https://github.com/GoogleCloudPlatform/pgadapter/issues/1833)) ([bcba310](https://github.com/GoogleCloudPlatform/pgadapter/commit/bcba310a40ecf28713b39d509be043a9d9e9b56f))
* update dependency io.opentelemetry:opentelemetry-exporter-otlp to v1.38.0 ([#1834](https://github.com/GoogleCloudPlatform/pgadapter/issues/1834)) ([afa762b](https://github.com/GoogleCloudPlatform/pgadapter/commit/afa762b63e139d010a03cfad6d2d01c21027a442))
* update dependency io.opentelemetry:opentelemetry-sdk to v1.38.0 ([#1835](https://github.com/GoogleCloudPlatform/pgadapter/issues/1835)) ([1a0dc0d](https://github.com/GoogleCloudPlatform/pgadapter/commit/1a0dc0df7a3db64e285cb3d29ae0c315127d60bd))
* update dependency io.opentelemetry:opentelemetry-sdk-metrics to v1.38.0 ([#1838](https://github.com/GoogleCloudPlatform/pgadapter/issues/1838)) ([b244de0](https://github.com/GoogleCloudPlatform/pgadapter/commit/b244de0a391052f94acf3547343444baca7dd677))
* update dependency org.hibernate.orm:hibernate-core to v6.5.1.final ([#1782](https://github.com/GoogleCloudPlatform/pgadapter/issues/1782)) ([3f9f240](https://github.com/GoogleCloudPlatform/pgadapter/commit/3f9f24048886f7bcc1cfb18f8e95530b52d21788))
* update dependency org.hibernate.orm:hibernate-core to v6.5.2.final ([#1811](https://github.com/GoogleCloudPlatform/pgadapter/issues/1811)) ([7c94c26](https://github.com/GoogleCloudPlatform/pgadapter/commit/7c94c26db3981ef2708d43d2b46b0d816a84c774))
* update dependency org.liquibase:liquibase-maven-plugin to v4.28.0 ([#1828](https://github.com/GoogleCloudPlatform/pgadapter/issues/1828)) ([509b41c](https://github.com/GoogleCloudPlatform/pgadapter/commit/509b41c96ddf433b812871da1229716986b1802b))
* update dependency org.postgresql:postgresql to v42.6.1 [security] ([#1830](https://github.com/GoogleCloudPlatform/pgadapter/issues/1830)) ([ffc3401](https://github.com/GoogleCloudPlatform/pgadapter/commit/ffc3401881bff901b35b867224bbeee89d17fdcf))
* update dependency org.postgresql:postgresql to v42.7.3 ([#1839](https://github.com/GoogleCloudPlatform/pgadapter/issues/1839)) ([63c50d3](https://github.com/GoogleCloudPlatform/pgadapter/commit/63c50d3482fe31385d4b4b71b3d00042152fd379))
* update dependency org.springframework.boot:spring-boot-starter-parent to v3.2.5 ([#1841](https://github.com/GoogleCloudPlatform/pgadapter/issues/1841)) ([6a727e5](https://github.com/GoogleCloudPlatform/pgadapter/commit/6a727e582317491c04ea5ce490e57b60601ca6bb))
* update dependency psycopg-binary to v3.1.19 ([#1792](https://github.com/GoogleCloudPlatform/pgadapter/issues/1792)) ([0363b10](https://github.com/GoogleCloudPlatform/pgadapter/commit/0363b10aac3191a01d1ce2a7ff01f232865159b0))
* update dependency pytz to v2024 ([#1693](https://github.com/GoogleCloudPlatform/pgadapter/issues/1693)) ([72dfc1f](https://github.com/GoogleCloudPlatform/pgadapter/commit/72dfc1fc0c15d28b8aa851ceeb8506d2f12b3c42))
* update dependency testcontainers to v4 ([#1795](https://github.com/GoogleCloudPlatform/pgadapter/issues/1795)) ([e49b85f](https://github.com/GoogleCloudPlatform/pgadapter/commit/e49b85f4f6fefc4f470b965a39f0acf25e50de67))
* update dependency ts-node to v10.9.2 ([#1799](https://github.com/GoogleCloudPlatform/pgadapter/issues/1799)) ([e31aa1a](https://github.com/GoogleCloudPlatform/pgadapter/commit/e31aa1a8294552adec0abdd5dc27ce7a01ffa2a0))
* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to cfb53f3 ([#1814](https://github.com/GoogleCloudPlatform/pgadapter/issues/1814)) ([fec2e7e](https://github.com/GoogleCloudPlatform/pgadapter/commit/fec2e7e783d8a470a06b1147c851b90658e4afb4))
* update golang docker tag to v1.22.3 ([#1753](https://github.com/GoogleCloudPlatform/pgadapter/issues/1753)) ([38feadf](https://github.com/GoogleCloudPlatform/pgadapter/commit/38feadf527e983d36585da0067884009f28e1df3))
* update module cloud.google.com/go/spanner to v1.62.0 ([#1786](https://github.com/GoogleCloudPlatform/pgadapter/issues/1786)) ([4142f0a](https://github.com/GoogleCloudPlatform/pgadapter/commit/4142f0a3ddee4e339fb1199eb7a995ec1a99e7e3))
* update module github.com/docker/docker to v26.1.2+incompatible ([#1754](https://github.com/GoogleCloudPlatform/pgadapter/issues/1754)) ([c9ab386](https://github.com/GoogleCloudPlatform/pgadapter/commit/c9ab38676bba36cda57cf3dd17de66fbbed737a1))
* update module github.com/docker/docker to v26.1.3+incompatible ([#1794](https://github.com/GoogleCloudPlatform/pgadapter/issues/1794)) ([8555bee](https://github.com/GoogleCloudPlatform/pgadapter/commit/8555bee3b66d8ee6789c269551ee229b36273314))
* update module github.com/googlecloudplatform/pgadapter/wrappers/golang to v0.0.0-20240516111254-4142f0a3ddee ([#1678](https://github.com/GoogleCloudPlatform/pgadapter/issues/1678)) ([1acf2d4](https://github.com/GoogleCloudPlatform/pgadapter/commit/1acf2d4bbc584de233f91a4a645dee366c1c8942))
* update module github.com/jackc/pgx/v4 to v4.18.3 ([#1756](https://github.com/GoogleCloudPlatform/pgadapter/issues/1756)) ([7e6d0a6](https://github.com/GoogleCloudPlatform/pgadapter/commit/7e6d0a6d28a46dbdfabd27f2917b2ba89c4743c0))
* update module github.com/jackc/pgx/v4 to v5 ([#1708](https://github.com/GoogleCloudPlatform/pgadapter/issues/1708)) ([f0b19cd](https://github.com/GoogleCloudPlatform/pgadapter/commit/f0b19cd920e86f7217b27f7d9f12b13ff8e5f78f))
* update module github.com/testcontainers/testcontainers-go to v0.31.0 ([#1757](https://github.com/GoogleCloudPlatform/pgadapter/issues/1757)) ([d26b3ac](https://github.com/GoogleCloudPlatform/pgadapter/commit/d26b3acc7236ebf664c3a637d61c3037b2dbfdcf))
* update module golang.org/x/oauth2 to v0.20.0 ([#1767](https://github.com/GoogleCloudPlatform/pgadapter/issues/1767)) ([b291bdd](https://github.com/GoogleCloudPlatform/pgadapter/commit/b291bdd1729398bba022f8cad6e4d3005b1c3a82))
* update module google.golang.org/api to v0.180.0 ([#1783](https://github.com/GoogleCloudPlatform/pgadapter/issues/1783)) ([69e4e93](https://github.com/GoogleCloudPlatform/pgadapter/commit/69e4e939b6983f1898dfe79ef2da1f79a06878e5))
* update module google.golang.org/api to v0.181.0 ([#1802](https://github.com/GoogleCloudPlatform/pgadapter/issues/1802)) ([f7dd6ab](https://github.com/GoogleCloudPlatform/pgadapter/commit/f7dd6ab01c755aea00c092f65160686e76df62d8))
* update spring-boot.version to v3 ([#1711](https://github.com/GoogleCloudPlatform/pgadapter/issues/1711)) ([a476185](https://github.com/GoogleCloudPlatform/pgadapter/commit/a476185f59573b1f0cdb4d7055ad19d255cc292a))
* update ubuntu docker tag to v24 ([#1785](https://github.com/GoogleCloudPlatform/pgadapter/issues/1785)) ([2cbbba8](https://github.com/GoogleCloudPlatform/pgadapter/commit/2cbbba8f155fb945e9c60f261f0d3cab177fe1d0))


### Documentation

* Django sample on emulator ([#1435](https://github.com/GoogleCloudPlatform/pgadapter/issues/1435)) ([d79421d](https://github.com/GoogleCloudPlatform/pgadapter/commit/d79421d3400265b1041f41f927b4e9d696f7623b))

## [0.33.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.33.0...v0.33.1) (2024-05-10)


### Dependencies

* update dependency testcontainers to v4 ([#1700](https://github.com/GoogleCloudPlatform/pgadapter/issues/1700)) ([e6f305a](https://github.com/GoogleCloudPlatform/pgadapter/commit/e6f305a57c5b57e8190b5f653168f8449f8a6f65))
* update eclipse-temurin docker tag to v22 ([#1701](https://github.com/GoogleCloudPlatform/pgadapter/issues/1701)) ([bfa3ed3](https://github.com/GoogleCloudPlatform/pgadapter/commit/bfa3ed3fd8b99cb07bc6c4370cdcd44bbb7e55cd))
* update gcr.io/google.com/cloudsdktool/google-cloud-cli docker tag to v474 ([#1702](https://github.com/GoogleCloudPlatform/pgadapter/issues/1702)) ([1351a6c](https://github.com/GoogleCloudPlatform/pgadapter/commit/1351a6cb7517a55c1802da444f24e242d71d0517))
* update module github.com/docker/docker to v26 ([#1703](https://github.com/GoogleCloudPlatform/pgadapter/issues/1703)) ([2839f6f](https://github.com/GoogleCloudPlatform/pgadapter/commit/2839f6feb133cafc799e3118aa51192ddcc7b480))

## [0.33.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.32.0...v0.33.0) (2024-05-01)


### Features

* log info to stdout and warnings and errors to stderr ([#1626](https://github.com/GoogleCloudPlatform/pgadapter/issues/1626)) ([19fbe8e](https://github.com/GoogleCloudPlatform/pgadapter/commit/19fbe8e53dc4d22f9f62efefe082c89c76e684eb))


### Bug Fixes

* add a random service name for OpenTelemetry ([#1629](https://github.com/GoogleCloudPlatform/pgadapter/issues/1629)) ([3cfabdd](https://github.com/GoogleCloudPlatform/pgadapter/commit/3cfabdd6d70b90a87c871dcbfba5df90e4433c42))
* add default replacement for obj_description ([#1686](https://github.com/GoogleCloudPlatform/pgadapter/issues/1686)) ([dc0555b](https://github.com/GoogleCloudPlatform/pgadapter/commit/dc0555b624d13131db0b60753d49b2bdd9d6408d))
* fix auto-detection of npgsql on Windows ([#1674](https://github.com/GoogleCloudPlatform/pgadapter/issues/1674)) ([6a31bb9](https://github.com/GoogleCloudPlatform/pgadapter/commit/6a31bb96c5f89d5b9258f55f37d95daab3cab8f5))
* skip test on emulator ([444e133](https://github.com/GoogleCloudPlatform/pgadapter/commit/444e133a2bde5a6851ff6849981896e32e89d748))


### Dependencies

* update alpine docker tag ([#1655](https://github.com/GoogleCloudPlatform/pgadapter/issues/1655)) ([0d6b9ec](https://github.com/GoogleCloudPlatform/pgadapter/commit/0d6b9ec38edbebcffa3461cece8d69bfbe55ba8c))
* update codecov/codecov-action action to v4 ([#1687](https://github.com/GoogleCloudPlatform/pgadapter/issues/1687)) ([825348c](https://github.com/GoogleCloudPlatform/pgadapter/commit/825348c89776e197c812b1710d2653a781b2819a))
* update dependency @google-cloud/spanner to v7 ([#1688](https://github.com/GoogleCloudPlatform/pgadapter/issues/1688)) ([e72bb70](https://github.com/GoogleCloudPlatform/pgadapter/commit/e72bb7040cf9f6b438622b7925ecd9a82ceccf13))
* update dependency com.google.cloud.tools:jib-maven-plugin to v3.4.2 ([#1656](https://github.com/GoogleCloudPlatform/pgadapter/issues/1656)) ([cc82ef7](https://github.com/GoogleCloudPlatform/pgadapter/commit/cc82ef772bb645be6ec05401e8c4fcdc56fd5992))
* update dependency django to ~=4.2.11 ([#1657](https://github.com/GoogleCloudPlatform/pgadapter/issues/1657)) ([e6e0144](https://github.com/GoogleCloudPlatform/pgadapter/commit/e6e0144715d592cb80f46d2d5eeb731b69e3ce26))
* update dependency flask to v2.3.3 ([#1667](https://github.com/GoogleCloudPlatform/pgadapter/issues/1667)) ([3268268](https://github.com/GoogleCloudPlatform/pgadapter/commit/3268268db0b3c88778e2d3a109846758f7118d0a))
* update dependency flask to v3 ([#1690](https://github.com/GoogleCloudPlatform/pgadapter/issues/1690)) ([1ec7503](https://github.com/GoogleCloudPlatform/pgadapter/commit/1ec7503df6cb31745d162b5f47a9f8e93cc827ab))
* update dependency google.auth to ~=2.29.0 ([#1668](https://github.com/GoogleCloudPlatform/pgadapter/issues/1668)) ([f44b056](https://github.com/GoogleCloudPlatform/pgadapter/commit/f44b0567bf261d706d4640fcd3cdea6613d40b22))
* update dependency io.hypersistence:hypersistence-utils-hibernate-63 to v3.7.5 ([#1676](https://github.com/GoogleCloudPlatform/pgadapter/issues/1676)) ([bc9fd09](https://github.com/GoogleCloudPlatform/pgadapter/commit/bc9fd09a4a2a3faff6c1e3456d0b7973523b3807))
* update dependency org.postgresql:postgresql to v42.7.3 ([#1648](https://github.com/GoogleCloudPlatform/pgadapter/issues/1648)) ([72c5c26](https://github.com/GoogleCloudPlatform/pgadapter/commit/72c5c260a8c867418433ff3abcf062cdb3fee29a))
* update dependency sinatra to v4 ([#1695](https://github.com/GoogleCloudPlatform/pgadapter/issues/1695)) ([ed9f78c](https://github.com/GoogleCloudPlatform/pgadapter/commit/ed9f78c0c46f56553239e2c5af9886c4bbdfdf7c))
* update dependency sqlalchemy to v1.4.52 ([#1649](https://github.com/GoogleCloudPlatform/pgadapter/issues/1649)) ([333facb](https://github.com/GoogleCloudPlatform/pgadapter/commit/333facb25c1e28bffd35f4a65eb28d496e47a872))
* update dependency ts-node to v10.9.2 ([#1650](https://github.com/GoogleCloudPlatform/pgadapter/issues/1650)) ([27b4262](https://github.com/GoogleCloudPlatform/pgadapter/commit/27b4262da604c3cefdb9b168fbf98508c60afc3d))
* update dependency typescript to v5.4.5 ([#1670](https://github.com/GoogleCloudPlatform/pgadapter/issues/1670)) ([950209f](https://github.com/GoogleCloudPlatform/pgadapter/commit/950209f34e3a9d05bf0a2ff3ea8ee06de339ae82))
* update golang docker tag ([#1671](https://github.com/GoogleCloudPlatform/pgadapter/issues/1671)) ([def1e60](https://github.com/GoogleCloudPlatform/pgadapter/commit/def1e602f4fcd9d129e915c38e6df2a197b27954))
* update junixsocket.version to v2.9.1 ([#1672](https://github.com/GoogleCloudPlatform/pgadapter/issues/1672)) ([d469790](https://github.com/GoogleCloudPlatform/pgadapter/commit/d469790b8c6345a0a668acd6a5e114242b1fb906))
* update maven docker tag to v3.9.6 ([#1651](https://github.com/GoogleCloudPlatform/pgadapter/issues/1651)) ([c836a30](https://github.com/GoogleCloudPlatform/pgadapter/commit/c836a30709ddc7f211613ae3a1c0be0033b9688c))
* update module cloud.google.com/go/spanner to v1.60.0 ([#1673](https://github.com/GoogleCloudPlatform/pgadapter/issues/1673)) ([df6445b](https://github.com/GoogleCloudPlatform/pgadapter/commit/df6445b05e8f568d6bbdcba47093847e2130ec5f))
* update module cloud.google.com/go/spanner to v1.61.0 ([#1682](https://github.com/GoogleCloudPlatform/pgadapter/issues/1682)) ([2753893](https://github.com/GoogleCloudPlatform/pgadapter/commit/2753893d6b86b57313c3e559efc7528ca4e01fac))
* update module github.com/jackc/pgx/v4 to v4.18.3 ([#1652](https://github.com/GoogleCloudPlatform/pgadapter/issues/1652)) ([08d8d52](https://github.com/GoogleCloudPlatform/pgadapter/commit/08d8d529cced892eb29500fb9517e907d2869916))
* update module github.com/jackc/pgx/v5 to v5.5.5 ([#1653](https://github.com/GoogleCloudPlatform/pgadapter/issues/1653)) ([a916cff](https://github.com/GoogleCloudPlatform/pgadapter/commit/a916cff9c545fcbb53816b98398f16c504c89f99))
* update module github.com/testcontainers/testcontainers-go to v0.30.0 ([#1680](https://github.com/GoogleCloudPlatform/pgadapter/issues/1680)) ([b34aeac](https://github.com/GoogleCloudPlatform/pgadapter/commit/b34aeac7e06a1fbe6061ab8923deffe854dcd054))
* update module golang.org/x/oauth2 to v0.19.0 ([#1681](https://github.com/GoogleCloudPlatform/pgadapter/issues/1681)) ([076db91](https://github.com/GoogleCloudPlatform/pgadapter/commit/076db91cf055925b49250e440b9c88d723b29a59))
* update module google.golang.org/api to v0.176.1 ([#1683](https://github.com/GoogleCloudPlatform/pgadapter/issues/1683)) ([16501dd](https://github.com/GoogleCloudPlatform/pgadapter/commit/16501dd5bb1ce6430a4f2a43ccb34b3e5fce75ab))
* update module google.golang.org/api to v0.177.0 ([#1697](https://github.com/GoogleCloudPlatform/pgadapter/issues/1697)) ([9be8009](https://github.com/GoogleCloudPlatform/pgadapter/commit/9be80092bf740b9d219fab79d469587915488d81))
* update python docker tag to v3.12 ([#1685](https://github.com/GoogleCloudPlatform/pgadapter/issues/1685)) ([296bf3a](https://github.com/GoogleCloudPlatform/pgadapter/commit/296bf3a1994af4906778f3b0af51afc9a2194dc5))
* update spring-boot.version to v2.7.18 ([#1654](https://github.com/GoogleCloudPlatform/pgadapter/issues/1654)) ([b886b67](https://github.com/GoogleCloudPlatform/pgadapter/commit/b886b67afa1991b92a46a3d34e2aaf1c923a94b7))


### Documentation

* add npgsql sample with emulator ([#1664](https://github.com/GoogleCloudPlatform/pgadapter/issues/1664)) ([a550255](https://github.com/GoogleCloudPlatform/pgadapter/commit/a550255d80ac4f795648af9e413c88f536679e35))

## [0.32.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.31.1...v0.32.0) (2024-03-26)


### Features

* support client lib's OpenTelemetry metrics ([#1561](https://github.com/GoogleCloudPlatform/pgadapter/issues/1561)) ([027417d](https://github.com/GoogleCloudPlatform/pgadapter/commit/027417d6dbdc2a5da21b45ca475413adfd7a13f1))
* support float4 data type ([#1481](https://github.com/GoogleCloudPlatform/pgadapter/issues/1481)) ([c2554fc](https://github.com/GoogleCloudPlatform/pgadapter/commit/c2554fc380f34e8dfffaea988df43d1c2d9580bb))


### Documentation

* document how to get 32-bit integers in node-postgres ([#1512](https://github.com/GoogleCloudPlatform/pgadapter/issues/1512)) ([d49e678](https://github.com/GoogleCloudPlatform/pgadapter/commit/d49e6781fce027436e08d81219c5d00c407b90a2))
* sleep 2s to ensure PGAdapter has started ([#1533](https://github.com/GoogleCloudPlatform/pgadapter/issues/1533)) ([8b1475c](https://github.com/GoogleCloudPlatform/pgadapter/commit/8b1475c63321fbf3d2cc2f0a89ac207be7bbcdd1))
* support read/write tx in latency comparison ([#1532](https://github.com/GoogleCloudPlatform/pgadapter/issues/1532)) ([7c14284](https://github.com/GoogleCloudPlatform/pgadapter/commit/7c1428441406a386f6db11a3d0a54260bacae83a))

## [0.31.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.31.0...v0.31.1) (2024-03-07)


### Bug Fixes

* boolean parser was case sensitive ([#1490](https://github.com/GoogleCloudPlatform/pgadapter/issues/1490)) ([5e97378](https://github.com/GoogleCloudPlatform/pgadapter/commit/5e97378775e63e5786dd30bdf55aa7f29da91d76))

## [0.31.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.30.0...v0.31.0) (2024-02-21)


### Features

* support set_config and current_setting ([#1437](https://github.com/GoogleCloudPlatform/pgadapter/issues/1437)) ([59d3250](https://github.com/GoogleCloudPlatform/pgadapter/commit/59d3250467ec988d546082e3fce9e955019ca5b4))


### Bug Fixes

* respect the SPANNER_EMULATOR_HOST env var ([#1432](https://github.com/GoogleCloudPlatform/pgadapter/issues/1432)) ([2f059f7](https://github.com/GoogleCloudPlatform/pgadapter/commit/2f059f7dc034a546bd3244923b159cfd2a0259d7))


### Dependencies

* remove junit dependency from compile path ([#1423](https://github.com/GoogleCloudPlatform/pgadapter/issues/1423)) ([9c315d1](https://github.com/GoogleCloudPlatform/pgadapter/commit/9c315d1ed41b97ffef69492d21b7939803bdd512))


### Documentation

* Ruby ActiveRecord bit-reversed sequence sample ([#1434](https://github.com/GoogleCloudPlatform/pgadapter/issues/1434)) ([176dd15](https://github.com/GoogleCloudPlatform/pgadapter/commit/176dd150f3e5baf5fbd8a37ef7a63edfa49d1a28))
* run Ruby ActiveRecord sample on emulator ([#1433](https://github.com/GoogleCloudPlatform/pgadapter/issues/1433)) ([cd6c9dc](https://github.com/GoogleCloudPlatform/pgadapter/commit/cd6c9dc9ae3492b9c561ca892cbbf518645be623))

## [0.30.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.29.1...v0.30.0) (2024-02-16)


### Features

* add sample for bit-reversed sequence with Hibernate / JPA ([#1387](https://github.com/GoogleCloudPlatform/pgadapter/issues/1387)) ([216efa6](https://github.com/GoogleCloudPlatform/pgadapter/commit/216efa6f4dd20ed322d0c7e4798752089a2dfa4b))
* bit-reversed sequences in SQLAlchemy ([#1405](https://github.com/GoogleCloudPlatform/pgadapter/issues/1405)) ([6a7d393](https://github.com/GoogleCloudPlatform/pgadapter/commit/6a7d393d5896d0c119c6ae9a4cc8b62dc67ea239))
* document and test ARRAY mapping for gorm ([#1400](https://github.com/GoogleCloudPlatform/pgadapter/issues/1400)) ([968ac2d](https://github.com/GoogleCloudPlatform/pgadapter/commit/968ac2daca2b07a7056df688a7986e565535f16d))
* gorm nested transactions ([#1401](https://github.com/GoogleCloudPlatform/pgadapter/issues/1401)) ([2636a49](https://github.com/GoogleCloudPlatform/pgadapter/commit/2636a49415061bb3b0e392d143e78a20dcd5e400))
* run SQLAlchemy2 sample on emulator ([#1403](https://github.com/GoogleCloudPlatform/pgadapter/issues/1403)) ([542f2dc](https://github.com/GoogleCloudPlatform/pgadapter/commit/542f2dc99ba72242c217078263a1e1dccc4068ad))
* support bit-reversed sequences in gorm ([#1397](https://github.com/GoogleCloudPlatform/pgadapter/issues/1397)) ([77d2307](https://github.com/GoogleCloudPlatform/pgadapter/commit/77d2307c322bef537a984628e1abbc83ca154f7d))
* support knex ([#1169](https://github.com/GoogleCloudPlatform/pgadapter/issues/1169)) ([0a78cf6](https://github.com/GoogleCloudPlatform/pgadapter/commit/0a78cf628bd18c60a6678404f4bc6f0c796cf898))
* support large batches in gorm ([#1399](https://github.com/GoogleCloudPlatform/pgadapter/issues/1399)) ([24e49de](https://github.com/GoogleCloudPlatform/pgadapter/commit/24e49de987abd154ea017f24a794066c9b204410))


### Bug Fixes

* allow space between timestamp and timezone ([#1390](https://github.com/GoogleCloudPlatform/pgadapter/issues/1390)) ([9e91973](https://github.com/GoogleCloudPlatform/pgadapter/commit/9e91973a3641e3209ed5479f6c77bf67ec77a954))
* limit the num bytes to write to length ([#1388](https://github.com/GoogleCloudPlatform/pgadapter/issues/1388)) ([028fdd4](https://github.com/GoogleCloudPlatform/pgadapter/commit/028fdd46d2069bec24b899d9167ed9c02c86d0d1))


### Performance Improvements

* support virtual threads on Java 21 and higher ([#1406](https://github.com/GoogleCloudPlatform/pgadapter/issues/1406)) ([ebdf1dd](https://github.com/GoogleCloudPlatform/pgadapter/commit/ebdf1dd624265d237ecf5f1d738dd9862f5ae49d))


### Dependencies

* bouncycastle was moved to new Maven coordinates ([#1420](https://github.com/GoogleCloudPlatform/pgadapter/issues/1420)) ([53b95ce](https://github.com/GoogleCloudPlatform/pgadapter/commit/53b95ce27ba88641ea271a857f803bb330526d83))
* bump Docker images to Java 21 ([#1410](https://github.com/GoogleCloudPlatform/pgadapter/issues/1410)) ([b696e7f](https://github.com/GoogleCloudPlatform/pgadapter/commit/b696e7f8a24386fd38fe2e407b0c6818f8021541))


### Documentation

* add sample for using bit-reversed sequence with plain Hibernate ([#1416](https://github.com/GoogleCloudPlatform/pgadapter/issues/1416)) ([ca23785](https://github.com/GoogleCloudPlatform/pgadapter/commit/ca237859625be7a8626cd79416af59baef16a0b7))
* remove samples for Cloud Run that embed PGAdapter in Docker image ([#1415](https://github.com/GoogleCloudPlatform/pgadapter/issues/1415)) ([d60dc31](https://github.com/GoogleCloudPlatform/pgadapter/commit/d60dc317fbce6cecace1342d9e0bbaa268f131f9))

## [0.29.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.29.0...v0.29.1) (2024-02-09)


### Bug Fixes

* add libs to Docker build with emulator ([#1375](https://github.com/GoogleCloudPlatform/pgadapter/issues/1375)) ([e74edfd](https://github.com/GoogleCloudPlatform/pgadapter/commit/e74edfd3ab138b029d66b517619a7d2cce9c7022))


### Performance Improvements

* reduce memory consumption during conversion of JSONB in binary format ([#1346](https://github.com/GoogleCloudPlatform/pgadapter/issues/1346)) ([adbbd2b](https://github.com/GoogleCloudPlatform/pgadapter/commit/adbbd2b2e0999fb1fb500ecf1f4560e8e678f6f4))

## [0.29.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.28.0...v0.29.0) (2024-02-06)


### Features

* support Emulator in the Go wrapper ([#1331](https://github.com/GoogleCloudPlatform/pgadapter/issues/1331)) ([9e106d5](https://github.com/GoogleCloudPlatform/pgadapter/commit/9e106d587e1f65495083b8fb096bd5c5a238272c))


### Bug Fixes

* do not allocate statement name if it fails ([#1252](https://github.com/GoogleCloudPlatform/pgadapter/issues/1252)) ([d438ce5](https://github.com/GoogleCloudPlatform/pgadapter/commit/d438ce52a2359c8bd312f3e0d71e6762db11d824))


### Documentation

* update JDBC sample to use emulator ([#1330](https://github.com/GoogleCloudPlatform/pgadapter/issues/1330)) ([0af129d](https://github.com/GoogleCloudPlatform/pgadapter/commit/0af129d7e94251559358ec69b8e9e48bef53316b))
* use emulator for the pgx sample ([#1332](https://github.com/GoogleCloudPlatform/pgadapter/issues/1332)) ([5f20e56](https://github.com/GoogleCloudPlatform/pgadapter/commit/5f20e5657ff6b1bf07be8213233eccb7a8980916))

## [0.28.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.27.1...v0.28.0) (2023-12-29)


### Features

* translate integrity constraint error codes ([#1266](https://github.com/GoogleCloudPlatform/pgadapter/issues/1266)) ([9d1ed5a](https://github.com/GoogleCloudPlatform/pgadapter/commit/9d1ed5a59b4198d31c39eefd30f7db15c15f4747))


### Bug Fixes

* support pg_database ([#1308](https://github.com/GoogleCloudPlatform/pgadapter/issues/1308)) ([55d1aac](https://github.com/GoogleCloudPlatform/pgadapter/commit/55d1aacc8fd2ae80051e17c1fee0881f06285576))
* update ycsb service account ([#1309](https://github.com/GoogleCloudPlatform/pgadapter/issues/1309)) ([771028b](https://github.com/GoogleCloudPlatform/pgadapter/commit/771028bc5498e88fcc4c4582d8647d1dac6fc2f5))
* use array lower bound 1 by default ([#1302](https://github.com/GoogleCloudPlatform/pgadapter/issues/1302)) ([78e01fa](https://github.com/GoogleCloudPlatform/pgadapter/commit/78e01fa93980923801b9688df93fda0ea8f495b0))


### Dependencies

* use libraries bom for google cloud deps ([#1301](https://github.com/GoogleCloudPlatform/pgadapter/issues/1301)) ([4575b29](https://github.com/GoogleCloudPlatform/pgadapter/commit/4575b29943de6ba3f9765a817dc5dcf33a438075))


### Documentation

* simplify the in-process sample ([#1273](https://github.com/GoogleCloudPlatform/pgadapter/issues/1273)) ([f8b3c9f](https://github.com/GoogleCloudPlatform/pgadapter/commit/f8b3c9f15339c9172caf614763f55944e095d201))

## [0.27.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.27.0...v0.27.1) (2023-11-23)


### Bug Fixes

* re-instante public constructor for ProxyServer ([#1216](https://github.com/GoogleCloudPlatform/pgadapter/issues/1216)) ([a8ce633](https://github.com/GoogleCloudPlatform/pgadapter/commit/a8ce6332aeefa4612956bab629721eeb87315d87))

## [0.27.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.26.0...v0.27.0) (2023-11-23)


### Features

* add OpenTelemetry tracing ([#1182](https://github.com/GoogleCloudPlatform/pgadapter/issues/1182)) ([26217a3](https://github.com/GoogleCloudPlatform/pgadapter/commit/26217a3a937d3004813ceeedcca8fe452d1a70d9))
* support PostgreSQL JDBC 42.7.0 ([#1208](https://github.com/GoogleCloudPlatform/pgadapter/issues/1208)) ([425d530](https://github.com/GoogleCloudPlatform/pgadapter/commit/425d530d6a54ee18bdef672ae067d5a9772da972))


### Documentation

* document emulator usage ([#1178](https://github.com/GoogleCloudPlatform/pgadapter/issues/1178)) ([539ea4d](https://github.com/GoogleCloudPlatform/pgadapter/commit/539ea4d44d0de70078ee0f8eab93ac5642362a41))

## [0.26.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.25.0...v0.26.0) (2023-11-07)


### Features

* improve logging of statement execution ([#1167](https://github.com/GoogleCloudPlatform/pgadapter/issues/1167)) ([ddc4c04](https://github.com/GoogleCloudPlatform/pgadapter/commit/ddc4c04c56a1bba71af7c526971bfff0ff39e751))


### Bug Fixes

* replace fully-qualified column names ([#1158](https://github.com/GoogleCloudPlatform/pgadapter/issues/1158)) ([aeb2e32](https://github.com/GoogleCloudPlatform/pgadapter/commit/aeb2e32e073b392af6c90cb1cdd0980f8723e243))


### Dependencies

* update github.com/googlecloudplatform/pgadapter/wrappers/golang digest to d26b77d ([#1091](https://github.com/GoogleCloudPlatform/pgadapter/issues/1091)) ([f6c22b6](https://github.com/GoogleCloudPlatform/pgadapter/commit/f6c22b69ae38d7e06e710192154c8278744cd308))
* update ycsb dependencies ([#1142](https://github.com/GoogleCloudPlatform/pgadapter/issues/1142)) ([7bb4af0](https://github.com/GoogleCloudPlatform/pgadapter/commit/7bb4af0fee07c8e38aac2ad9d58a41cbf70e9b69))


### Documentation

* add protocol hint to pgbench documentation ([#1140](https://github.com/GoogleCloudPlatform/pgadapter/issues/1140)) ([05bed1e](https://github.com/GoogleCloudPlatform/pgadapter/commit/05bed1e486fe78f2bfc85722a01ef94c2f2d2bac))

## [0.25.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.24.0...v0.25.0) (2023-10-14)


### Features

* support drop cascade ([#841](https://github.com/GoogleCloudPlatform/pgadapter/issues/841)) ([0ffa659](https://github.com/GoogleCloudPlatform/pgadapter/commit/0ffa6598120b914737519b45914cc149cedffc77))


### Bug Fixes

* accept statements with only comments ([#1122](https://github.com/GoogleCloudPlatform/pgadapter/issues/1122)) ([7439aac](https://github.com/GoogleCloudPlatform/pgadapter/commit/7439aacd7b93d3f40015ea41744ce2d71c23ebb7))


### Dependencies

* bump spanner to 6.51.0 ([#1121](https://github.com/GoogleCloudPlatform/pgadapter/issues/1121)) ([e2e326b](https://github.com/GoogleCloudPlatform/pgadapter/commit/e2e326b9932c30a4eef6c531a80365765659cb9c))
* update dependency npgsql to v7.0.6 ([#1094](https://github.com/GoogleCloudPlatform/pgadapter/issues/1094)) ([56b1894](https://github.com/GoogleCloudPlatform/pgadapter/commit/56b18945a4e62b8fecf389a5191bc14ebd38bac8))
* update dependency sqlalchemy to v1.4.49 ([#1095](https://github.com/GoogleCloudPlatform/pgadapter/issues/1095)) ([de12090](https://github.com/GoogleCloudPlatform/pgadapter/commit/de12090539bb85a8a43ae542d23c6d337f3897a0))
* update module github.com/docker/docker to v23.0.7+incompatible ([#1096](https://github.com/GoogleCloudPlatform/pgadapter/issues/1096)) ([4384ffb](https://github.com/GoogleCloudPlatform/pgadapter/commit/4384ffbd690268af4de3756c8a02c7b84062d1ab))
* update spring-boot.version to v2.7.16 ([#1098](https://github.com/GoogleCloudPlatform/pgadapter/issues/1098)) ([9c0b9d9](https://github.com/GoogleCloudPlatform/pgadapter/commit/9c0b9d9b61ea55be6c5ff3b4814b08ffed2c0694))

## [0.24.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.23.1...v0.24.0) (2023-09-21)


### Features

* translate Aborted to SerializationFailure errors ([#1045](https://github.com/GoogleCloudPlatform/pgadapter/issues/1045)) ([e5fce8b](https://github.com/GoogleCloudPlatform/pgadapter/commit/e5fce8b9fecd6efbbdf97c406a96504a30643a81))


### Dependencies

* bump Spanner to 6.47.0 ([#1047](https://github.com/GoogleCloudPlatform/pgadapter/issues/1047)) ([bccdcbc](https://github.com/GoogleCloudPlatform/pgadapter/commit/bccdcbc77bd318579cf60773c3d3f2351b8aa742))


### Documentation

* add missing 's' in fully qualified name in error message ([54182d0](https://github.com/GoogleCloudPlatform/pgadapter/commit/54182d0a1a1c3f2aa8425ecc36ead103d2ba3ec5))
* add missing 's' in fully qualified name in error message ([#1058](https://github.com/GoogleCloudPlatform/pgadapter/issues/1058)) ([3db97ba](https://github.com/GoogleCloudPlatform/pgadapter/commit/3db97ba5115be7ed0a87eb8af3cd59e69eb966f0))
* update Hibernate sample to Hibernate 6.2 ([#1020](https://github.com/GoogleCloudPlatform/pgadapter/issues/1020)) ([71dc0ef](https://github.com/GoogleCloudPlatform/pgadapter/commit/71dc0efa00cbbb66b755e839c16498f36e72793d))
* use Go wrapper for gorm sample ([#1055](https://github.com/GoogleCloudPlatform/pgadapter/issues/1055)) ([bc71c8b](https://github.com/GoogleCloudPlatform/pgadapter/commit/bc71c8be1962a1807313b2527255bb40601baa74))

## [0.23.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.23.0...v0.23.1) (2023-09-07)


### Documentation

* include dependencies in sample README ([#1001](https://github.com/GoogleCloudPlatform/pgadapter/issues/1001)) ([d2c5529](https://github.com/GoogleCloudPlatform/pgadapter/commit/d2c55299ff2e5a5d7a57a3266776304129d14109))
* modify pgx sample to use Go PGAdapter wrapper ([#927](https://github.com/GoogleCloudPlatform/pgadapter/issues/927)) ([3514bbc](https://github.com/GoogleCloudPlatform/pgadapter/commit/3514bbc7d618e8c5112e1af7a2288f79a667c0c5))
* use Options Builder for samples ([#918](https://github.com/GoogleCloudPlatform/pgadapter/issues/918)) ([cc982c6](https://github.com/GoogleCloudPlatform/pgadapter/commit/cc982c62453a3a84b966e8b8f8064dbd81f7c73a))


### Dependencies

* bump GitHub Actions gcloud ([#1028](https://github.com/GoogleCloudPlatform/pgadapter/issues/1028)) ([0215ea3](https://github.com/GoogleCloudPlatform/pgadapter/commit/0215ea35854030dfe315fe303eb5d6ab3d47f92d))
* bump Spring Boot to 3.1.3 for Cloud Run sample ([#1023](https://github.com/GoogleCloudPlatform/pgadapter/issues/1023)) ([bc2ed9e](https://github.com/GoogleCloudPlatform/pgadapter/commit/bc2ed9ee911d2616ad6be8b62a14d4f8deb09099))
* import Spanner pom instead of individual deps ([#986](https://github.com/GoogleCloudPlatform/pgadapter/issues/986)) ([be3d7fd](https://github.com/GoogleCloudPlatform/pgadapter/commit/be3d7fd4b052052009182a83af1d6fd0f6d9a3c1))

## [0.23.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.22.1...v0.23.0) (2023-08-10)


### Features

* add Go wrapper for PGAdapter ([#926](https://github.com/GoogleCloudPlatform/pgadapter/issues/926)) ([5bb71b0](https://github.com/GoogleCloudPlatform/pgadapter/commit/5bb71b038325426ac520ee89dae4ae66dba1b305))
* create options builder ([#917](https://github.com/GoogleCloudPlatform/pgadapter/issues/917)) ([3ceec38](https://github.com/GoogleCloudPlatform/pgadapter/commit/3ceec3827768f9a7637e1b9e2c3eeb8906e57e60))


### Documentation

* Cloud Run sidecar with .NET sample app ([#965](https://github.com/GoogleCloudPlatform/pgadapter/issues/965)) ([bae6f23](https://github.com/GoogleCloudPlatform/pgadapter/commit/bae6f23b8862929b14b0abfc98f2e6c2f1f8305a))
* Cloud Run sidecar with Go sample app ([#962](https://github.com/GoogleCloudPlatform/pgadapter/issues/962)) ([03fdbf1](https://github.com/GoogleCloudPlatform/pgadapter/commit/03fdbf172401616401c8de5db5a84910b4b1abdf))
* Cloud Run sidecar with Java app sample ([#959](https://github.com/GoogleCloudPlatform/pgadapter/issues/959)) ([e6603ef](https://github.com/GoogleCloudPlatform/pgadapter/commit/e6603ef73a734ebfdd08a52c11cf3264e645a3f8))
* Cloud Run sidecar with Node.js sample app ([#963](https://github.com/GoogleCloudPlatform/pgadapter/issues/963)) ([dd2d420](https://github.com/GoogleCloudPlatform/pgadapter/commit/dd2d4208e5c77ee740378e976284a048465e6003))
* Cloud Run sidecar with Python sample app ([#964](https://github.com/GoogleCloudPlatform/pgadapter/issues/964)) ([81d0d36](https://github.com/GoogleCloudPlatform/pgadapter/commit/81d0d360d03a597ff7242ce7254013180160d2b3))
* Cloud Run sidecar with Ruby sample app ([#966](https://github.com/GoogleCloudPlatform/pgadapter/issues/966)) ([e9914b3](https://github.com/GoogleCloudPlatform/pgadapter/commit/e9914b39951b4b579853c9a884f758598bcd27c7))
* create generic cloud-run sidecar sample ([#973](https://github.com/GoogleCloudPlatform/pgadapter/issues/973)) ([00ce9b5](https://github.com/GoogleCloudPlatform/pgadapter/commit/00ce9b5d3dd9bb5d7792f6cd03294c518cece232))


### Dependencies

* bump Spanner to 6.45.0 ([#974](https://github.com/GoogleCloudPlatform/pgadapter/issues/974)) ([f39d70f](https://github.com/GoogleCloudPlatform/pgadapter/commit/f39d70fd614a776196f0ecc2ecfe485e39bb4111))
* update dependabot config ([#938](https://github.com/GoogleCloudPlatform/pgadapter/issues/938)) ([16adeab](https://github.com/GoogleCloudPlatform/pgadapter/commit/16adeab4f521f05f4a2524e774f008234f0a4cb1))

## [0.22.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.22.0...v0.22.1) (2023-07-03)


### Documentation

* add sample for Spring Data JPA ([#892](https://github.com/GoogleCloudPlatform/pgadapter/issues/892)) ([abb7f12](https://github.com/GoogleCloudPlatform/pgadapter/commit/abb7f12e233c561a01af8ef075fcad699d279215))
* document mysql import steps ([#872](https://github.com/GoogleCloudPlatform/pgadapter/issues/872)) ([5088c64](https://github.com/GoogleCloudPlatform/pgadapter/commit/5088c64e76027466493fa0f43be4d67495226292))
* emphasize running PGAdapter in-process ([#913](https://github.com/GoogleCloudPlatform/pgadapter/issues/913)) ([fea8f3f](https://github.com/GoogleCloudPlatform/pgadapter/commit/fea8f3f3650fc1084201a0aecc6cc82b6b516d70))

## [0.22.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.21.0...v0.22.0) (2023-07-01)


### Features

* create local PostgreSQL copy and support pg_dump and pg_restore ([#878](https://github.com/GoogleCloudPlatform/pgadapter/issues/878)) ([ff0d5ea](https://github.com/GoogleCloudPlatform/pgadapter/commit/ff0d5ea6507408b8443395b82f2a8729e6c4cec0))
* replace 'for update' clauses with LOCK_SCANNED_RANGES=exclusive hint ([#699](https://github.com/GoogleCloudPlatform/pgadapter/issues/699)) ([08b567c](https://github.com/GoogleCloudPlatform/pgadapter/commit/08b567c8c4163c8c72342c4ff2b1f92b5076a0fc))
* support replacement of DDL statements ([#893](https://github.com/GoogleCloudPlatform/pgadapter/issues/893)) ([7880f1f](https://github.com/GoogleCloudPlatform/pgadapter/commit/7880f1fef8629c532a2726b70a755e1e753c712b))


### Bug Fixes

* remove invalid BootstrapMessage length check ([#910](https://github.com/GoogleCloudPlatform/pgadapter/issues/910)) ([be431a8](https://github.com/GoogleCloudPlatform/pgadapter/commit/be431a8b453f7731522d42e0b775ffbdba2f5346))


### Dependencies

* bump Spanner client to 6.43.0 ([#875](https://github.com/GoogleCloudPlatform/pgadapter/issues/875)) ([08fa0ad](https://github.com/GoogleCloudPlatform/pgadapter/commit/08fa0adff4fb0abffb383ea4602842ac044cee2f))


### Documentation

* add Cloud Run sample for Java ([#883](https://github.com/GoogleCloudPlatform/pgadapter/issues/883)) ([ddbba41](https://github.com/GoogleCloudPlatform/pgadapter/commit/ddbba4114aa84739106bda0b5f260b6ab32c55ce))
* add Cloud Run sample for Python ([#884](https://github.com/GoogleCloudPlatform/pgadapter/issues/884)) ([576a56a](https://github.com/GoogleCloudPlatform/pgadapter/commit/576a56ae5113514a56681abaac2acb6a8f4f1c57))
* add sample for Node.js with Cloud Run ([#885](https://github.com/GoogleCloudPlatform/pgadapter/issues/885)) ([7b03c4e](https://github.com/GoogleCloudPlatform/pgadapter/commit/7b03c4ed512e4ef173c3e4f6750d496f5d5e9c24))
* Go sample equal to the other samples ([#886](https://github.com/GoogleCloudPlatform/pgadapter/issues/886)) ([f7ef506](https://github.com/GoogleCloudPlatform/pgadapter/commit/f7ef5060a6aebf0d1ede1d9da26b3ff036c3f45b))
* update IntelliJ example to allow all databases ([#890](https://github.com/GoogleCloudPlatform/pgadapter/issues/890)) ([62afdf9](https://github.com/GoogleCloudPlatform/pgadapter/commit/62afdf9f479b08b12c2df528480995b6e088bfee))

## [0.21.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.20.0...v0.21.0) (2023-06-07)


### Features

* support cursors and foreign data wrapper ([#797](https://github.com/GoogleCloudPlatform/pgadapter/issues/797)) ([5ee2200](https://github.com/GoogleCloudPlatform/pgadapter/commit/5ee220070257f8abf1106caf1fde1bd779ed25ec))
* support setting the well-known client ([#837](https://github.com/GoogleCloudPlatform/pgadapter/issues/837)) ([045156c](https://github.com/GoogleCloudPlatform/pgadapter/commit/045156cda729975f34c63a084c606470903850ef))


### Documentation

* document how to connect to IntelliJ ([#870](https://github.com/GoogleCloudPlatform/pgadapter/issues/870)) ([35ec68f](https://github.com/GoogleCloudPlatform/pgadapter/commit/35ec68f78598ce45246ffbaa9092caac58070bb3))

## [0.20.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.19.1...v0.20.0) (2023-05-26)


### Features

* add support for Ruby ActiveRecord ([#749](https://github.com/GoogleCloudPlatform/pgadapter/issues/749)) ([442e45c](https://github.com/GoogleCloudPlatform/pgadapter/commit/442e45ceef9e8ac9d834126a3f90d03b75b6821a))
* detect relation not found errors ([#834](https://github.com/GoogleCloudPlatform/pgadapter/issues/834)) ([8d21df7](https://github.com/GoogleCloudPlatform/pgadapter/commit/8d21df7e427fbbbff75ab71cac04adb339eba49e))


### Bug Fixes

* latency benchmark should use random local port ([#843](https://github.com/GoogleCloudPlatform/pgadapter/issues/843)) ([e15711f](https://github.com/GoogleCloudPlatform/pgadapter/commit/e15711f4ef0c80c391b4df70abb349029e6c80cc))

## [0.19.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.19.0...v0.19.1) (2023-05-17)


### Performance Improvements

* add latency comparision test ([#790](https://github.com/GoogleCloudPlatform/pgadapter/issues/790)) ([9be6b09](https://github.com/GoogleCloudPlatform/pgadapter/commit/9be6b09d5e156d7f916d25467ca679e028aa19d1))
* bundle Ready response with the rest ([#806](https://github.com/GoogleCloudPlatform/pgadapter/issues/806)) ([af98023](https://github.com/GoogleCloudPlatform/pgadapter/commit/af98023a7363d6a2bb2bfb356b747f3ed8499e0e))

## [0.19.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.18.4...v0.19.0) (2023-05-05)


### Features

* automatically add LIMIT clause ([#792](https://github.com/GoogleCloudPlatform/pgadapter/issues/792)) ([c382392](https://github.com/GoogleCloudPlatform/pgadapter/commit/c38239213dabab0c17cd1b1ffedfe033607cbcbc))
* emulate pg_class and related tables ([#766](https://github.com/GoogleCloudPlatform/pgadapter/issues/766)) ([e602750](https://github.com/GoogleCloudPlatform/pgadapter/commit/e60275074ca7de8e88d63c6aa7465d90780b9a59))
* support savepoints ([#796](https://github.com/GoogleCloudPlatform/pgadapter/issues/796)) ([570fb96](https://github.com/GoogleCloudPlatform/pgadapter/commit/570fb96b4b42e903000e4e5efd3428bfca90f57d))


### Documentation

* add sample for Cloud Run ([#770](https://github.com/GoogleCloudPlatform/pgadapter/issues/770)) ([751030d](https://github.com/GoogleCloudPlatform/pgadapter/commit/751030db44797ab5a006b6b0ffadc34d66bb16c3))
* document psycopg3 and SQLAlchemy 2.x support ([#801](https://github.com/GoogleCloudPlatform/pgadapter/issues/801)) ([fe73c63](https://github.com/GoogleCloudPlatform/pgadapter/commit/fe73c6353cfa539e5f73945fa74e0d9df5d5b02e))

## [0.18.4](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.18.3...v0.18.4) (2023-04-15)


### Documentation

* recommend psycopg3 over psycopg2 ([#742](https://github.com/GoogleCloudPlatform/pgadapter/issues/742)) ([8aec410](https://github.com/GoogleCloudPlatform/pgadapter/commit/8aec410c4ff14df6b3787d0988bb868665cdf1b7))


### Dependencies

* bump JDBC driver to 42.6.0 ([#747](https://github.com/GoogleCloudPlatform/pgadapter/issues/747)) ([9bdb5f4](https://github.com/GoogleCloudPlatform/pgadapter/commit/9bdb5f477ffcfd3861e43305bcf8c229a437b7e8))
* bump Spanner client lib version to 6.40.0 ([#781](https://github.com/GoogleCloudPlatform/pgadapter/issues/781)) ([419c833](https://github.com/GoogleCloudPlatform/pgadapter/commit/419c8336eed28115520e4cc03d28b2ff60415138))
* pin the SQLAlchemy 2.x version used for tests ([#759](https://github.com/GoogleCloudPlatform/pgadapter/issues/759)) ([2a78f4c](https://github.com/GoogleCloudPlatform/pgadapter/commit/2a78f4cd0b72f0f7432081816a3b6173ed65c613))

## [0.18.3](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.18.2...v0.18.3) (2023-03-20)


### Bug Fixes

* close SpannerPool at shutdown ([#734](https://github.com/GoogleCloudPlatform/pgadapter/issues/734)) ([d67a75f](https://github.com/GoogleCloudPlatform/pgadapter/commit/d67a75f4be16db958cfb268277649a62d5e99e7c))


### Documentation

* add psycopg3 sample with embedded PGAdapter ([#733](https://github.com/GoogleCloudPlatform/pgadapter/issues/733)) ([0250b21](https://github.com/GoogleCloudPlatform/pgadapter/commit/0250b2165247bbc5ee8a48874822c11f264a9a86))
* add sample application for JDBC ([#592](https://github.com/GoogleCloudPlatform/pgadapter/issues/592)) ([c1a5635](https://github.com/GoogleCloudPlatform/pgadapter/commit/c1a56358030c97b20d6ff3d774be26b755f837bf))
* document SQLAlchemy 2.x experimental support ([#728](https://github.com/GoogleCloudPlatform/pgadapter/issues/728)) ([6a40e9e](https://github.com/GoogleCloudPlatform/pgadapter/commit/6a40e9e5a54d161dc44280c4c6a6a7d09cbb2490))
* pgx sample using embedded PGAdapter ([#732](https://github.com/GoogleCloudPlatform/pgadapter/issues/732)) ([7c95781](https://github.com/GoogleCloudPlatform/pgadapter/commit/7c9578165aebade978054aedd440db4349080d23))

## [0.18.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.18.1...v0.18.2) (2023-03-17)


### Bug Fixes

* add support for getting arrays using npgsql ([#722](https://github.com/GoogleCloudPlatform/pgadapter/issues/722)) ([6988ad1](https://github.com/GoogleCloudPlatform/pgadapter/commit/6988ad17c06a9e9197fd71922492ff76eafb280b))


### Documentation

* add documentation and sample for GKE sidecar proxy ([#718](https://github.com/GoogleCloudPlatform/pgadapter/issues/718)) ([f4246bd](https://github.com/GoogleCloudPlatform/pgadapter/commit/f4246bd81e66ffe7f20c9f78f5e59302635de5ed)), closes [#701](https://github.com/GoogleCloudPlatform/pgadapter/issues/701)

## [0.18.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.18.0...v0.18.1) (2023-03-09)


### Bug Fixes

* the JDBC reWriteBatchedInserts=true option could cause errors in DML batches ([#713](https://github.com/GoogleCloudPlatform/pgadapter/issues/713)) ([36bff88](https://github.com/GoogleCloudPlatform/pgadapter/commit/36bff88c6476d4e0f3b8f20797182eab56646143))

## [0.18.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.17.0...v0.18.0) (2023-03-06)


### Features

* support arrays in copy operations ([#690](https://github.com/GoogleCloudPlatform/pgadapter/issues/690)) ([ac624e5](https://github.com/GoogleCloudPlatform/pgadapter/commit/ac624e51e7949362f85b11e5f79199f13d5e140c))


### Bug Fixes

* add pg_sequence and pg_sequences views ([#700](https://github.com/GoogleCloudPlatform/pgadapter/issues/700)) ([2ad990a](https://github.com/GoogleCloudPlatform/pgadapter/commit/2ad990a86def4b01aaf97475d5325e0f6c3266c9))
* allow unquoted text values in arrays ([#706](https://github.com/GoogleCloudPlatform/pgadapter/issues/706)) ([b09f540](https://github.com/GoogleCloudPlatform/pgadapter/commit/b09f540eff12e76d9d2059537d27a335efb77c65))
* support information_schema.sequences ([#708](https://github.com/GoogleCloudPlatform/pgadapter/issues/708)) ([c043c46](https://github.com/GoogleCloudPlatform/pgadapter/commit/c043c46f811a68bc537c13ff35840d413b0d786b)), closes [#705](https://github.com/GoogleCloudPlatform/pgadapter/issues/705)
* timestamp arrays should use timestamptz_array OID ([#691](https://github.com/GoogleCloudPlatform/pgadapter/issues/691)) ([52cac8c](https://github.com/GoogleCloudPlatform/pgadapter/commit/52cac8ceb00af6d5b88476146c24beb2a3b6b34d))

## [0.17.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.16.0...v0.17.0) (2023-02-24)


### Features

* allow timestamp param values in brackets ([#661](https://github.com/GoogleCloudPlatform/pgadapter/issues/661)) ([f84235f](https://github.com/GoogleCloudPlatform/pgadapter/commit/f84235ff5bfc372a1d11c191b1743ac3a29ba41b))
* support ARRAY typed query parameters ([#653](https://github.com/GoogleCloudPlatform/pgadapter/issues/653)) ([104c200](https://github.com/GoogleCloudPlatform/pgadapter/commit/104c20035c93060352f4832d4d2e6be876fa11c7))


### Bug Fixes

* support 'localtime' as a timezone ([#625](https://github.com/GoogleCloudPlatform/pgadapter/issues/625)) ([f9973f1](https://github.com/GoogleCloudPlatform/pgadapter/commit/f9973f1e51946b6635b224bd8ebdeb9099cb53ce))


### Performance Improvements

* do not create a transaction for describe+execute ([#660](https://github.com/GoogleCloudPlatform/pgadapter/issues/660)) ([e3856ce](https://github.com/GoogleCloudPlatform/pgadapter/commit/e3856ce0e8963cf16cb84ce48e79a3ea39aebd0c))


### Documentation

* add example for using stale reads ([#643](https://github.com/GoogleCloudPlatform/pgadapter/issues/643)) ([a8022c2](https://github.com/GoogleCloudPlatform/pgadapter/commit/a8022c2063a102bf0c0471f399ed610c797301de))
* added jsonb in the sample ([#647](https://github.com/GoogleCloudPlatform/pgadapter/issues/647)) ([01785fa](https://github.com/GoogleCloudPlatform/pgadapter/commit/01785fabd5d556da7237cf9d368cbd168eeea690))
* emphasize that internal debugging is for internal use ([#612](https://github.com/GoogleCloudPlatform/pgadapter/issues/612)) ([005b7f0](https://github.com/GoogleCloudPlatform/pgadapter/commit/005b7f049a69d86986501d8688c8cd2af7a6de49))


### Dependencies

* add dependabot for ecosystem tests and samples ([#675](https://github.com/GoogleCloudPlatform/pgadapter/issues/675)) ([3a6ee4e](https://github.com/GoogleCloudPlatform/pgadapter/commit/3a6ee4e5733e03c0db8c6b968b778224b935b380))
* bump node-postgres to 8.9.0 ([#663](https://github.com/GoogleCloudPlatform/pgadapter/issues/663)) ([ee436f0](https://github.com/GoogleCloudPlatform/pgadapter/commit/ee436f074f3d8aa28244deab9fd375de47b37b45))
* setup dependabot for npgsql tests ([#668](https://github.com/GoogleCloudPlatform/pgadapter/issues/668)) ([e85d38c](https://github.com/GoogleCloudPlatform/pgadapter/commit/e85d38c881c38bb0faa8d41c0778f1f53dd92b73))

## [0.16.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.15.0...v0.16.0) (2023-02-05)


### Features

* allow unsupported OIDs as param types ([#604](https://github.com/GoogleCloudPlatform/pgadapter/issues/604)) ([5e9f95a](https://github.com/GoogleCloudPlatform/pgadapter/commit/5e9f95a720f1648236b39167b227cc70bd40e323))
* make table and function replacements client-aware ([#605](https://github.com/GoogleCloudPlatform/pgadapter/issues/605)) ([ad49e99](https://github.com/GoogleCloudPlatform/pgadapter/commit/ad49e990298d0e91736d4f5afe581d2f1411b5ca))


### Bug Fixes

* binary copy header should be included in first data message ([#609](https://github.com/GoogleCloudPlatform/pgadapter/issues/609)) ([2fbf89e](https://github.com/GoogleCloudPlatform/pgadapter/commit/2fbf89e6a6b3ba0b66f126abf019e386e9276d4c))
* copy to for a query would fail with a column list ([#616](https://github.com/GoogleCloudPlatform/pgadapter/issues/616)) ([16f030e](https://github.com/GoogleCloudPlatform/pgadapter/commit/16f030e3f6b93ae0a243b6c495b0c906403c5e16))
* CopyResponse did not return correct column format ([#633](https://github.com/GoogleCloudPlatform/pgadapter/issues/633)) ([dc0d482](https://github.com/GoogleCloudPlatform/pgadapter/commit/dc0d482ffb61d1857a3f49fc424a07d72886b460))
* csv copy header was repeated for each row ([#619](https://github.com/GoogleCloudPlatform/pgadapter/issues/619)) ([622c49a](https://github.com/GoogleCloudPlatform/pgadapter/commit/622c49a02cf2a865874764f44a77b96539382be0))
* empty copy from stdin statements could be unresponsive ([#617](https://github.com/GoogleCloudPlatform/pgadapter/issues/617)) ([c576124](https://github.com/GoogleCloudPlatform/pgadapter/commit/c576124e40ad7f07ee0d1e2f3090886896c70dc3))
* empty partitions could skip binary copy header ([#615](https://github.com/GoogleCloudPlatform/pgadapter/issues/615)) ([e7dd650](https://github.com/GoogleCloudPlatform/pgadapter/commit/e7dd6508015ed45147af59c25f95e18628461d85))
* show statements failed in pgx ([#629](https://github.com/GoogleCloudPlatform/pgadapter/issues/629)) ([734f521](https://github.com/GoogleCloudPlatform/pgadapter/commit/734f52176f75e4ccb0b8bddc96eae49ace9ab19e))
* support end-of-data record in COPY ([#602](https://github.com/GoogleCloudPlatform/pgadapter/issues/602)) ([8b705e8](https://github.com/GoogleCloudPlatform/pgadapter/commit/8b705e8f917035cbabe9e6751008e93692355158))


### Dependencies

* update Spanner client to 6.35.1 ([#607](https://github.com/GoogleCloudPlatform/pgadapter/issues/607)) ([0c607c7](https://github.com/GoogleCloudPlatform/pgadapter/commit/0c607c7c1bce48139f28688a5d7f1e202d839860))


### Documentation

* document pgbench usage ([#603](https://github.com/GoogleCloudPlatform/pgadapter/issues/603)) ([5a62bf6](https://github.com/GoogleCloudPlatform/pgadapter/commit/5a62bf64c56a976625e2c707b6d049e593cddc96))
* document unix domain sockets with Docker ([#622](https://github.com/GoogleCloudPlatform/pgadapter/issues/622)) ([e4e41f7](https://github.com/GoogleCloudPlatform/pgadapter/commit/e4e41f70e5ad23d8e7d6f2a1bc1851458466bbb6))

## [0.15.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.14.1...v0.15.0) (2023-01-18)


### Features

* allow decimal values to be used for int params ([#564](https://github.com/GoogleCloudPlatform/pgadapter/issues/564)) ([3aecf34](https://github.com/GoogleCloudPlatform/pgadapter/commit/3aecf34aa1500fc593c3a33d4eab132f24fbb2d8))
* auto-detect npgsql ([#559](https://github.com/GoogleCloudPlatform/pgadapter/issues/559)) ([e1e8526](https://github.com/GoogleCloudPlatform/pgadapter/commit/e1e85267b8b77a853916b911b37548bd3f5f97c7))
* support more timestamp values for query parameters ([#565](https://github.com/GoogleCloudPlatform/pgadapter/issues/565)) ([5905213](https://github.com/GoogleCloudPlatform/pgadapter/commit/5905213b9b662b1f1bb8afc1ef0ca4a5cdaf7097))
* support TRUNCATE ([#533](https://github.com/GoogleCloudPlatform/pgadapter/issues/533)) ([293aaaa](https://github.com/GoogleCloudPlatform/pgadapter/commit/293aaaa9f0db0dada42e246708678501aba39ea6))
* support VACUUM as a no-op ([#532](https://github.com/GoogleCloudPlatform/pgadapter/issues/532)) ([20dc062](https://github.com/GoogleCloudPlatform/pgadapter/commit/20dc062c1d10b69377c5d7da26c2bf12dc7fd00d))


### Bug Fixes

* potential session leak when using prepared statements in autocommit mode ([#591](https://github.com/GoogleCloudPlatform/pgadapter/issues/591)) ([185dcd5](https://github.com/GoogleCloudPlatform/pgadapter/commit/185dcd5635d0a8c042cc8975ccb58b331dd29eb7))
* support ([#586](https://github.com/GoogleCloudPlatform/pgadapter/issues/586)) ([c91fe66](https://github.com/GoogleCloudPlatform/pgadapter/commit/c91fe6651d7040680211db4b2fecea6c26a69e31)), closes [#581](https://github.com/GoogleCloudPlatform/pgadapter/issues/581)


### Performance Improvements

* keep converted bytes ([#584](https://github.com/GoogleCloudPlatform/pgadapter/issues/584)) ([1486bc4](https://github.com/GoogleCloudPlatform/pgadapter/commit/1486bc4a57ac70155f67823ca82063956122d772))

## [0.14.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.14.0...v0.14.1) (2023-01-06)


### Bug Fixes

* enable gracefully stopping Docker container ([#554](https://github.com/GoogleCloudPlatform/pgadapter/issues/554)) ([80e9c8b](https://github.com/GoogleCloudPlatform/pgadapter/commit/80e9c8b988a168b30d44335b5de3c09e57c18d76))


### Performance Improvements

* reduce conversion time for timestamptz, date and bytea ([#572](https://github.com/GoogleCloudPlatform/pgadapter/issues/572)) ([bb73990](https://github.com/GoogleCloudPlatform/pgadapter/commit/bb739901bd875a7c706377dc065c1936db56e5d7))

## [0.14.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.13.1...v0.14.0) (2022-12-16)


### Features

* support Connection API options in connection string ([#542](https://github.com/GoogleCloudPlatform/pgadapter/issues/542)) ([6247412](https://github.com/GoogleCloudPlatform/pgadapter/commit/6247412b4b0d578f638d763c6470c44db9ddf246))
* support force_autocommit ([#541](https://github.com/GoogleCloudPlatform/pgadapter/issues/541)) ([52fba80](https://github.com/GoogleCloudPlatform/pgadapter/commit/52fba801f20c2bcdc1fa9e78e29bd3d25b18eeb0))


### Documentation

* added sample application model for Django ([#539](https://github.com/GoogleCloudPlatform/pgadapter/issues/539)) ([72b173a](https://github.com/GoogleCloudPlatform/pgadapter/commit/72b173af7130e24a6e3309535a117aaa90df17d6))

## [0.13.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.13.0...v0.13.1) (2022-12-09)


### Bug Fixes

* allow start ddl batch / run batch in one query string ([#529](https://github.com/GoogleCloudPlatform/pgadapter/issues/529)) ([2ffb290](https://github.com/GoogleCloudPlatform/pgadapter/commit/2ffb290bf661d99bba6648460c25d73b47fc2bf4))
* always return timestamp in microsecond precision ([#513](https://github.com/GoogleCloudPlatform/pgadapter/issues/513)) ([e385dd3](https://github.com/GoogleCloudPlatform/pgadapter/commit/e385dd3a7fb2cef2d02616853c283d4869d0f32d))


### Documentation

* document node-postgres support ([#489](https://github.com/GoogleCloudPlatform/pgadapter/issues/489)) ([61c6459](https://github.com/GoogleCloudPlatform/pgadapter/commit/61c64593f08899653cfdbddab8b8b5705cd2be0c))

## [0.13.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.12.0...v0.13.0) (2022-12-07)


### Features

* accept UUID as a parameter value ([#518](https://github.com/GoogleCloudPlatform/pgadapter/issues/518)) ([46941ab](https://github.com/GoogleCloudPlatform/pgadapter/commit/46941ab318e4269061336e2ecb95a4402cf2a5e5))
* support 'select version()' and similar ([#495](https://github.com/GoogleCloudPlatform/pgadapter/issues/495)) ([fbd16ec](https://github.com/GoogleCloudPlatform/pgadapter/commit/fbd16ecd44d12ffb65b85555d2ddef0cc533b4be))
* Support Describe message for DDL statements and other no-result statements ([#501](https://github.com/GoogleCloudPlatform/pgadapter/issues/501)) ([cb616d8](https://github.com/GoogleCloudPlatform/pgadapter/commit/cb616d8f64c6aabe0422020d7ce2bc90734ff837))
* support DML RETURNING clause ([#498](https://github.com/GoogleCloudPlatform/pgadapter/issues/498)) ([c1d7e4e](https://github.com/GoogleCloudPlatform/pgadapter/commit/c1d7e4eff240449245f223bc17793f393cafea2f))
* support more than 50 query parameters ([#527](https://github.com/GoogleCloudPlatform/pgadapter/issues/527)) ([9fca9ba](https://github.com/GoogleCloudPlatform/pgadapter/commit/9fca9ba487515d63b586bb4ed6329f2d84d98996))
* use session timezone to format timestamps ([#470](https://github.com/GoogleCloudPlatform/pgadapter/issues/470)) ([d84564d](https://github.com/GoogleCloudPlatform/pgadapter/commit/d84564dc45a4259c3b8246d05c66a2645cb92f2d))


### Bug Fixes

* client side results were not returned ([#493](https://github.com/GoogleCloudPlatform/pgadapter/issues/493)) ([5e9e85e](https://github.com/GoogleCloudPlatform/pgadapter/commit/5e9e85e72b7d51bb6426ad963521fb3e24fa36bb))
* pg_catalog tables were not replaced for information_schema queries ([#494](https://github.com/GoogleCloudPlatform/pgadapter/issues/494)) ([e1f02fe](https://github.com/GoogleCloudPlatform/pgadapter/commit/e1f02fed232c09c96adb426b9f8ce91d61c6659d))


### Documentation

* [WIP] Hibernate sample ([#373](https://github.com/GoogleCloudPlatform/pgadapter/issues/373)) ([7125c91](https://github.com/GoogleCloudPlatform/pgadapter/commit/7125c9110eab429ea311676445c71308c1018aac))
* document Liquibase Pilot Support ([#485](https://github.com/GoogleCloudPlatform/pgadapter/issues/485)) ([745089f](https://github.com/GoogleCloudPlatform/pgadapter/commit/745089f8d7f6df2401eb0fb15cca80c85dc18437))
* document Support for gorm ([#469](https://github.com/GoogleCloudPlatform/pgadapter/issues/469)) ([0b962af](https://github.com/GoogleCloudPlatform/pgadapter/commit/0b962af9f0037b7fb86225ed0b3f89c072bf7bcf))
* remove limitation for RETURNING and generated columns for gorm ([#526](https://github.com/GoogleCloudPlatform/pgadapter/issues/526)) ([0420e99](https://github.com/GoogleCloudPlatform/pgadapter/commit/0420e997fb1c334bd08ee2507ca73ad11426e370))

## [0.12.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.11.0...v0.12.0) (2022-11-02)


### Features

* reimplement COPY parser to support more options and legacy syntax ([#410](https://github.com/GoogleCloudPlatform/pgadapter/issues/410)) ([b8a38dd](https://github.com/GoogleCloudPlatform/pgadapter/commit/b8a38ddf5236222c458b24658dc4d1c75bcc9c19))
* replace sequences query with empty table ([#366](https://github.com/GoogleCloudPlatform/pgadapter/issues/366)) ([170dc7c](https://github.com/GoogleCloudPlatform/pgadapter/commit/170dc7ced61d355fa8ae50e40608f271be056ae7))


### Bug Fixes

* DDL batch errors halfway were not propagated ([#444](https://github.com/GoogleCloudPlatform/pgadapter/issues/444)) ([fc6efa4](https://github.com/GoogleCloudPlatform/pgadapter/commit/fc6efa409e9060a66a6e6fd099c4add92ef3a968)), closes [#443](https://github.com/GoogleCloudPlatform/pgadapter/issues/443)

## [0.11.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.10.1...v0.11.0) (2022-10-28)


### Features

* add setting for copy_commit_priority ([#426](https://github.com/GoogleCloudPlatform/pgadapter/issues/426)) ([6d23184](https://github.com/GoogleCloudPlatform/pgadapter/commit/6d231847491895b1c5261eff97e810faa68c4e47))


### Bug Fixes

* close buffers used by Converter after use ([#434](https://github.com/GoogleCloudPlatform/pgadapter/issues/434)) ([4b0b500](https://github.com/GoogleCloudPlatform/pgadapter/commit/4b0b500e977aefa28e30a2b3bf2b9dba5729b757))
* memory leak caused by ConnectionHandler not removed from map ([#437](https://github.com/GoogleCloudPlatform/pgadapter/issues/437)) ([6ef7240](https://github.com/GoogleCloudPlatform/pgadapter/commit/6ef7240017e7fee9786132c92ac32b3aecc6f63c))
* use copy commit timeout for all RPCs ([#427](https://github.com/GoogleCloudPlatform/pgadapter/issues/427)) ([0381a0c](https://github.com/GoogleCloudPlatform/pgadapter/commit/0381a0c03aa8b2791ac7dc55c7b34e6b759b8192))


### Documentation

* document support for psycopg2 ([#395](https://github.com/GoogleCloudPlatform/pgadapter/issues/395)) ([676ddcd](https://github.com/GoogleCloudPlatform/pgadapter/commit/676ddcd05cd1f3cefca08dfec252d7c2771baa67))

## [0.10.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.10.0...v0.10.1) (2022-10-21)


### Performance Improvements

* use low latency TCP options ([#414](https://github.com/GoogleCloudPlatform/pgadapter/issues/414)) ([684506a](https://github.com/GoogleCloudPlatform/pgadapter/commit/684506a53a2747e843d7bbcb69a2f7e95f2413db))


### Documentation

* add FAQ entries for Docker ([#411](https://github.com/GoogleCloudPlatform/pgadapter/issues/411)) ([cdfb76a](https://github.com/GoogleCloudPlatform/pgadapter/commit/cdfb76ac0566141d2cf5c9a4d28df7edf7b25b26))

## [0.10.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.9.0...v0.10.0) (2022-10-14)


### Features

* add experimental support for node-postgres ([#362](https://github.com/GoogleCloudPlatform/pgadapter/issues/362)) ([9e3e952](https://github.com/GoogleCloudPlatform/pgadapter/commit/9e3e95284a34516967f2acdd2acfeb94ab50a2ea))
* added support for Django specific statement ([#382](https://github.com/GoogleCloudPlatform/pgadapter/issues/382)) ([1137ed1](https://github.com/GoogleCloudPlatform/pgadapter/commit/1137ed16725e7735da72573124244e05503bb19e))


### Performance Improvements

* copy binary can write directly to a byte buffer ([#385](https://github.com/GoogleCloudPlatform/pgadapter/issues/385)) ([18ddbdd](https://github.com/GoogleCloudPlatform/pgadapter/commit/18ddbddcbf2e66f3719fdbb1a43b021c571444e1))
* do not create a new parser for each column ([#383](https://github.com/GoogleCloudPlatform/pgadapter/issues/383)) ([5352f79](https://github.com/GoogleCloudPlatform/pgadapter/commit/5352f791f23689503d3b49c3ee300baa9622ab87))
* write converted values directly to a byte buffer ([#384](https://github.com/GoogleCloudPlatform/pgadapter/issues/384)) ([bec1657](https://github.com/GoogleCloudPlatform/pgadapter/commit/bec1657a43500c1f61126c744ad5b95cdce4c2e7))


### Documentation

* document how to set a statement timeout ([#390](https://github.com/GoogleCloudPlatform/pgadapter/issues/390)) ([2db00f9](https://github.com/GoogleCloudPlatform/pgadapter/commit/2db00f9d1b0c92d7266cb75ad14d924bb42c6543))

## [0.9.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.8.0...v0.9.0) (2022-10-11)


### Features

* added support for the set and show time zone ([#361](https://github.com/GoogleCloudPlatform/pgadapter/issues/361)) ([66e3788](https://github.com/GoogleCloudPlatform/pgadapter/commit/66e3788fa794b2200dca160214a8b2b3a998952e))


### Bug Fixes

* bind to all loopback addresses ([#375](https://github.com/GoogleCloudPlatform/pgadapter/issues/375)) ([82bc566](https://github.com/GoogleCloudPlatform/pgadapter/commit/82bc566bcd7a45c5679bdb33bae693055593edab))
* exceptions without messages could cause NullPointerExceptions ([#381](https://github.com/GoogleCloudPlatform/pgadapter/issues/381)) ([3a9a55e](https://github.com/GoogleCloudPlatform/pgadapter/commit/3a9a55ea3d3f6f7297c4747c3dff3689e42d25fa))


### Documentation

* add docs tag for dependency ([#374](https://github.com/GoogleCloudPlatform/pgadapter/issues/374)) ([a619595](https://github.com/GoogleCloudPlatform/pgadapter/commit/a619595f91946a0c720867adfb4cc474ad6838fd))
* add sample for gorm ([#351](https://github.com/GoogleCloudPlatform/pgadapter/issues/351)) ([840ab53](https://github.com/GoogleCloudPlatform/pgadapter/commit/840ab53b0160c182ddd33808c72a907d101cbaaf))
* document support for JDBC and pgx ([#352](https://github.com/GoogleCloudPlatform/pgadapter/issues/352)) ([847a2e3](https://github.com/GoogleCloudPlatform/pgadapter/commit/847a2e3df2e9dcadbadf752cac0abdd73f91f4d8))

## [0.8.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.7.0...v0.8.0) (2022-09-25)


### Features

* enable SSL connections ([#358](https://github.com/GoogleCloudPlatform/pgadapter/issues/358)) ([c856ce2](https://github.com/GoogleCloudPlatform/pgadapter/commit/c856ce2fa84c1ccb1f4ede31307f7914ea77e002))
* JSONB support ([#328](https://github.com/GoogleCloudPlatform/pgadapter/issues/328)) ([0ec6c7c](https://github.com/GoogleCloudPlatform/pgadapter/commit/0ec6c7c57c9b557fc722c020b299c181aacb7cd0))
* make guess types configurable ([#347](https://github.com/GoogleCloudPlatform/pgadapter/issues/347)) ([87415dd](https://github.com/GoogleCloudPlatform/pgadapter/commit/87415dd08de85ff7906a509e483772308a7c618d))
* support OAuth2 token authentication ([#360](https://github.com/GoogleCloudPlatform/pgadapter/issues/360)) ([0cedf15](https://github.com/GoogleCloudPlatform/pgadapter/commit/0cedf15a95b154bfb2c0f493e932b70035e4738c))


### Bug Fixes

* cancel requests were ignored ([#356](https://github.com/GoogleCloudPlatform/pgadapter/issues/356)) ([2b5add0](https://github.com/GoogleCloudPlatform/pgadapter/commit/2b5add0f37abb8391df85150bb4ac70a82aaa1d9))


### Documentation

* document max 50 parameters limit ([#355](https://github.com/GoogleCloudPlatform/pgadapter/issues/355)) ([7e2fc78](https://github.com/GoogleCloudPlatform/pgadapter/commit/7e2fc78749b0da53da091e9d90003fbd373423d5))

## [0.7.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.6.1...v0.7.0) (2022-09-10)


### Features

* add COPY settings to session state ([#338](https://github.com/GoogleCloudPlatform/pgadapter/issues/338)) ([31a2faf](https://github.com/GoogleCloudPlatform/pgadapter/commit/31a2faff3cf65578dd4a9a129113cd949cf19298))
* add ddl_transaction_mode and replace_pg_catalog_tables settings ([#334](https://github.com/GoogleCloudPlatform/pgadapter/issues/334)) ([aed2b4d](https://github.com/GoogleCloudPlatform/pgadapter/commit/aed2b4d8559e84efc34c981b40e31213fee3d076))
* allow setting the server version number in startup msg ([#336](https://github.com/GoogleCloudPlatform/pgadapter/issues/336)) ([808217e](https://github.com/GoogleCloudPlatform/pgadapter/commit/808217ea8661c7b7aa57d59c9028e12e650bbb1f))
* auto-convert explicit DDL transactions to batches ([#292](https://github.com/GoogleCloudPlatform/pgadapter/issues/292)) ([612fc44](https://github.com/GoogleCloudPlatform/pgadapter/commit/612fc44b1bba70d86a33baae2c78bdf8ceb3dc66))
* execute INFORMATION_SCHEMA in single-use transaction ([#276](https://github.com/GoogleCloudPlatform/pgadapter/issues/276)) ([fa7fe13](https://github.com/GoogleCloudPlatform/pgadapter/commit/fa7fe135161399dc599d9ef5991ab1eb42e5f120))
* ignore named primary keys with correct name ([#286](https://github.com/GoogleCloudPlatform/pgadapter/issues/286)) ([6d90366](https://github.com/GoogleCloudPlatform/pgadapter/commit/6d903666025b43c328ffd3aad31e9cea35a215cb))
* manage session state ([#305](https://github.com/GoogleCloudPlatform/pgadapter/issues/305)) ([9e4d391](https://github.com/GoogleCloudPlatform/pgadapter/commit/9e4d391b2bf5e8c35cf85d67d9586bdda756f2a7))
* PREPARE statement support ([#332](https://github.com/GoogleCloudPlatform/pgadapter/issues/332)) ([980e764](https://github.com/GoogleCloudPlatform/pgadapter/commit/980e764c4febb7a741a96279741b8ca66c89b26c))
* replace pg_catalog tables with common table expressions ([#331](https://github.com/GoogleCloudPlatform/pgadapter/issues/331)) ([4b01399](https://github.com/GoogleCloudPlatform/pgadapter/commit/4b01399e5f127900d4d9f9039f5972e07577c39e))
* select current_schema ([#273](https://github.com/GoogleCloudPlatform/pgadapter/issues/273)) ([b80069d](https://github.com/GoogleCloudPlatform/pgadapter/commit/b80069d555c593730aa31a36b4c77e037f9c52b1))
* set default PG version reported by PGAdapter to 14.1 ([#303](https://github.com/GoogleCloudPlatform/pgadapter/issues/303)) ([4dcceb1](https://github.com/GoogleCloudPlatform/pgadapter/commit/4dcceb1916fb63ed8b27d247aaa51d5a4404d0dd))
* support (ignore) show and set search_path ([#288](https://github.com/GoogleCloudPlatform/pgadapter/issues/288)) ([93d8c14](https://github.com/GoogleCloudPlatform/pgadapter/commit/93d8c140bfbcdc17daaaece4a66b649d701f7777))
* support pg_settings table as CTE ([#307](https://github.com/GoogleCloudPlatform/pgadapter/issues/307)) ([a5e5634](https://github.com/GoogleCloudPlatform/pgadapter/commit/a5e563419cd0cc83557719991469ff606429a976))


### Bug Fixes

* ( and ) are allowed at the end of keywords ([#312](https://github.com/GoogleCloudPlatform/pgadapter/issues/312)) ([f3ebfb5](https://github.com/GoogleCloudPlatform/pgadapter/commit/f3ebfb58a6f20ade8e3ad295038ee9a906faa65b))
* allow 'T' in timestamp values in COPY operations ([#319](https://github.com/GoogleCloudPlatform/pgadapter/issues/319)) ([a239328](https://github.com/GoogleCloudPlatform/pgadapter/commit/a2393283c01c3b46da874e0b0b457da24794a1d6))
* backslash is not a valid quote escape ([#317](https://github.com/GoogleCloudPlatform/pgadapter/issues/317)) ([dc32af4](https://github.com/GoogleCloudPlatform/pgadapter/commit/dc32af4a7cd6b4546292c2936b805a635acf8bf1))
* catch unknown types in RowDescription ([#343](https://github.com/GoogleCloudPlatform/pgadapter/issues/343)) ([6562014](https://github.com/GoogleCloudPlatform/pgadapter/commit/65620142574a61070b13f397e2fb9caeb44670c1))
* correctly detect end of unquoted identifier ([#301](https://github.com/GoogleCloudPlatform/pgadapter/issues/301)) ([e31fd02](https://github.com/GoogleCloudPlatform/pgadapter/commit/e31fd021ff0a6c27aa5b2b31e71c6cb371d0bde2))
* hint for large copy operations missed 'spanner.' namespace ([#304](https://github.com/GoogleCloudPlatform/pgadapter/issues/304)) ([a5e8afc](https://github.com/GoogleCloudPlatform/pgadapter/commit/a5e8afc797c983908a1524032590991a9eaa4ea9))
* remove Spanner error prefixes ([#306](https://github.com/GoogleCloudPlatform/pgadapter/issues/306)) ([819a653](https://github.com/GoogleCloudPlatform/pgadapter/commit/819a6535536ea74ea68e7f21684271fe1b5f51d7))
* translate queries for all table types in JDBC metadata ([#295](https://github.com/GoogleCloudPlatform/pgadapter/issues/295)) ([4cb43e6](https://github.com/GoogleCloudPlatform/pgadapter/commit/4cb43e643f7648f00869247b55a6c3118edbb6d9))
* use a longer timeout for Commit for COPY ([#308](https://github.com/GoogleCloudPlatform/pgadapter/issues/308)) ([0f4dea7](https://github.com/GoogleCloudPlatform/pgadapter/commit/0f4dea7c85ff0d6611ecaa143d37f3e396bd7bab))
* use main thread for CopyDataReceiver ([#345](https://github.com/GoogleCloudPlatform/pgadapter/issues/345)) ([687c952](https://github.com/GoogleCloudPlatform/pgadapter/commit/687c9521ecb081f65062521e39820b7fedfccdd4))


### Performance Improvements

* treat 'flush and sync' as 'sync' ([#285](https://github.com/GoogleCloudPlatform/pgadapter/issues/285)) ([7fc5d51](https://github.com/GoogleCloudPlatform/pgadapter/commit/7fc5d51805722aadf968cb520f789f4f98ac70b8))


### Dependencies

* bump google-cloud-spanner from 6.27.0 to 6.28.0 ([#324](https://github.com/GoogleCloudPlatform/pgadapter/issues/324)) ([029da7e](https://github.com/GoogleCloudPlatform/pgadapter/commit/029da7e03f5c457130bd837e702248088083bf0e))


### Documentation

* document all command line arguments ([#296](https://github.com/GoogleCloudPlatform/pgadapter/issues/296)) ([e4b32e2](https://github.com/GoogleCloudPlatform/pgadapter/commit/e4b32e2a6ec7e7d196ae6e0f9d77bb58fcafa64b))
* document COPY TO STDOUT ([#297](https://github.com/GoogleCloudPlatform/pgadapter/issues/297)) ([3dbb19f](https://github.com/GoogleCloudPlatform/pgadapter/commit/3dbb19f0293d2e9d79ab84f3c1a2c5d389424b5a))
* document psycopg2 usage ([#344](https://github.com/GoogleCloudPlatform/pgadapter/issues/344)) ([4144c2d](https://github.com/GoogleCloudPlatform/pgadapter/commit/4144c2d61774d74b4982654fa381198ec899a8ac))
* Liquibase samples and tests ([#291](https://github.com/GoogleCloudPlatform/pgadapter/issues/291)) ([d471056](https://github.com/GoogleCloudPlatform/pgadapter/commit/d471056e4e775b6469e740fce465b30d57cdb0f9))

## [0.6.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.6.0...v0.6.1) (2022-07-13)


### Bug Fixes

* prepared statement could return error 'This ResultSet is closed' ([#279](https://github.com/GoogleCloudPlatform/pgadapter/issues/279)) ([3383738](https://github.com/GoogleCloudPlatform/pgadapter/commit/33837384b2c926e268934a082406056070f1f21b)), closes [#278](https://github.com/GoogleCloudPlatform/pgadapter/issues/278)

## [0.6.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.5.1...v0.6.0) (2022-07-11)


### Features

* COPY my_table FROM STDIN BINARY ([#261](https://github.com/GoogleCloudPlatform/pgadapter/issues/261)) ([7155783](https://github.com/GoogleCloudPlatform/pgadapter/commit/7155783f69f1250f1310ab0a4108f9b65e7bc757))
* COPY my_table TO STDOUT ([#269](https://github.com/GoogleCloudPlatform/pgadapter/issues/269)) ([393b520](https://github.com/GoogleCloudPlatform/pgadapter/commit/393b52061df760ebfccd911f56ed0b29e539c9d5))
* COPY my_table TO STDOUT BINARY  ([#271](https://github.com/GoogleCloudPlatform/pgadapter/issues/271)) ([d8c4c77](https://github.com/GoogleCloudPlatform/pgadapter/commit/d8c4c77c1a60efdf2132b63f7b06ebda273b61f0))
* support \l meta command ([#215](https://github.com/GoogleCloudPlatform/pgadapter/issues/215)) ([b9d0363](https://github.com/GoogleCloudPlatform/pgadapter/commit/b9d03630b4b6e1d659b5498cd05acc70b798fbb8))
* support COPY statement in a batch of sql statements ([#217](https://github.com/GoogleCloudPlatform/pgadapter/issues/217)) ([d39cec8](https://github.com/GoogleCloudPlatform/pgadapter/commit/d39cec800d7738b8d0708fd7f3a0f99497854846))
* support IF [NOT] EXISTS for DDL statements ([#224](https://github.com/GoogleCloudPlatform/pgadapter/issues/224)) ([703a25d](https://github.com/GoogleCloudPlatform/pgadapter/commit/703a25dc62312b6143dd7cbf87f54ca86cb51352))


### Bug Fixes

* copy could return wrong error message ([#252](https://github.com/GoogleCloudPlatform/pgadapter/issues/252)) ([6ad4aa2](https://github.com/GoogleCloudPlatform/pgadapter/commit/6ad4aa26b950026fbd9e8d1cf0f93d4d11dbf990))
* COPY null values caused NullPointerException ([#254](https://github.com/GoogleCloudPlatform/pgadapter/issues/254)) ([cd34476](https://github.com/GoogleCloudPlatform/pgadapter/commit/cd3447683e055fe37eefbaf732b3662f8884707c))
* order parameters by index and not textual value ([#239](https://github.com/GoogleCloudPlatform/pgadapter/issues/239)) ([d472639](https://github.com/GoogleCloudPlatform/pgadapter/commit/d472639625e3ae2ee4e6ba71bd75a2dc56becb39))
* parse table names with schema prefix ([#232](https://github.com/GoogleCloudPlatform/pgadapter/issues/232)) ([cbdf28d](https://github.com/GoogleCloudPlatform/pgadapter/commit/cbdf28dcd3ae0299f49b335c2effe398a55e9c87))
* respect result format code from Bind msg ([#238](https://github.com/GoogleCloudPlatform/pgadapter/issues/238)) ([708fa42](https://github.com/GoogleCloudPlatform/pgadapter/commit/708fa42137966a580b0309e751b326da30f107f2))
* skip bytes in an invalid stream defensively ([#241](https://github.com/GoogleCloudPlatform/pgadapter/issues/241)) ([1c60253](https://github.com/GoogleCloudPlatform/pgadapter/commit/1c60253d4879d8fe3f07756a9c05aa319d817e24))


### Documentation

* add authentication faq entry ([#244](https://github.com/GoogleCloudPlatform/pgadapter/issues/244)) ([d5cc7e3](https://github.com/GoogleCloudPlatform/pgadapter/commit/d5cc7e306ef51f67ca411785585bd7592e89f686))
* add connection tips for pgx ([#234](https://github.com/GoogleCloudPlatform/pgadapter/issues/234)) ([1ac2a70](https://github.com/GoogleCloudPlatform/pgadapter/commit/1ac2a706db012f6b3244e2fcb7d9649ddad0ad61))
* add connection tips for pgx ([#234](https://github.com/GoogleCloudPlatform/pgadapter/issues/234)) ([684a068](https://github.com/GoogleCloudPlatform/pgadapter/commit/684a0680bdbf03881c14bcb45dea9240f94f416a))
* document JDBC connection tips and performance considerations ([#233](https://github.com/GoogleCloudPlatform/pgadapter/issues/233)) ([5a09690](https://github.com/GoogleCloudPlatform/pgadapter/commit/5a096901b47acbb86d5087f9564745d871569a90))
* move COPY documentation to separate file ([#246](https://github.com/GoogleCloudPlatform/pgadapter/issues/246)) ([54251aa](https://github.com/GoogleCloudPlatform/pgadapter/commit/54251aaee78f8c7b789be57d5606a8ffac8d5c7d))
* update readme to reflect latest version ([#229](https://github.com/GoogleCloudPlatform/pgadapter/issues/229)) ([ea998bf](https://github.com/GoogleCloudPlatform/pgadapter/commit/ea998bf03f0a14be5127851432655cc23f09b767))

## [0.5.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.5.0...v0.5.1) (2022-06-22)


### Bug Fixes

* correctly skip nested block comments ([#219](https://github.com/GoogleCloudPlatform/pgadapter/issues/219)) ([c9903da](https://github.com/GoogleCloudPlatform/pgadapter/commit/c9903da8d5fda6bf45f4cbfdff9d243be97f68dd))
* unix domain sockets failed for msg size > 8Kb on MacOS ([#188](https://github.com/GoogleCloudPlatform/pgadapter/issues/188)) ([bc778ec](https://github.com/GoogleCloudPlatform/pgadapter/commit/bc778ec252c9f98c4dabb98d61e532623b6a1ce5))


### Dependencies

* bump junixsockets to 2.5.0 ([#186](https://github.com/GoogleCloudPlatform/pgadapter/issues/186)) ([58d09cb](https://github.com/GoogleCloudPlatform/pgadapter/commit/58d09cb4d94b0e7b3b85fc83f63e4c4e27e80291))
* enable dependabot ([#187](https://github.com/GoogleCloudPlatform/pgadapter/issues/187)) ([1bf14c8](https://github.com/GoogleCloudPlatform/pgadapter/commit/1bf14c8c51aaf55f3038734dab0228d1b96d0b71))
* remove custom Maven plugin versions ([#214](https://github.com/GoogleCloudPlatform/pgadapter/issues/214)) ([1392a7a](https://github.com/GoogleCloudPlatform/pgadapter/commit/1392a7af55a40f58ca287bf0ec537994b097f807))


### Documentation

* add documentation for connection options ([#212](https://github.com/GoogleCloudPlatform/pgadapter/issues/212)) ([837fe31](https://github.com/GoogleCloudPlatform/pgadapter/commit/837fe31cc8777095961e4b402ef70ed754342d19))
* mark drivers as having experimental support ([#189](https://github.com/GoogleCloudPlatform/pgadapter/issues/189)) ([5ab7caa](https://github.com/GoogleCloudPlatform/pgadapter/commit/5ab7caaf9fe0e67e78f6101439ee87d1932cce04))
* update README to reflect recent updates ([#190](https://github.com/GoogleCloudPlatform/pgadapter/issues/190)) ([d0c52bf](https://github.com/GoogleCloudPlatform/pgadapter/commit/d0c52bff3d4ab43012bb94da5bfdbc3689343e50))

## [0.5.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.4.2...v0.5.0) (2022-06-13)


### Features

* add support for describe statement ([#125](https://github.com/GoogleCloudPlatform/pgadapter/issues/125)) ([52452d7](https://github.com/GoogleCloudPlatform/pgadapter/commit/52452d72d284009deea69b29f2a77dd885f0e1fe))
* add support for extended query protocol batching ([#168](https://github.com/GoogleCloudPlatform/pgadapter/issues/168)) ([30607f0](https://github.com/GoogleCloudPlatform/pgadapter/commit/30607f017b0001dce74d2874f1031a98d75ef917))
* automatically detect client that is connected ([#169](https://github.com/GoogleCloudPlatform/pgadapter/issues/169)) ([f11f459](https://github.com/GoogleCloudPlatform/pgadapter/commit/f11f4593a0b5e7e32e70795d4c4bb3b929873672))
* enable authentication ([#174](https://github.com/GoogleCloudPlatform/pgadapter/issues/174)) ([2e34c84](https://github.com/GoogleCloudPlatform/pgadapter/commit/2e34c84f954a770902374d9f16ae9c41e1342ee9))
* handle implicit transactions and errors in batches ([#127](https://github.com/GoogleCloudPlatform/pgadapter/issues/127)) ([23702ee](https://github.com/GoogleCloudPlatform/pgadapter/commit/23702ee0e584f767fb5d62162f5961ed10d8e90a))
* support unix domain sockets ([#150](https://github.com/GoogleCloudPlatform/pgadapter/issues/150)) ([cec7d43](https://github.com/GoogleCloudPlatform/pgadapter/commit/cec7d43bc49f6d2140c420449bb45927442ddf0d))


### Bug Fixes

* clear statement tag before auto rollback ([#147](https://github.com/GoogleCloudPlatform/pgadapter/issues/147)) ([994976f](https://github.com/GoogleCloudPlatform/pgadapter/commit/994976ff675661a2877b7a87e8a3b21560404b23)), closes [#146](https://github.com/GoogleCloudPlatform/pgadapter/issues/146)
* error handling for extended query protocol ([#149](https://github.com/GoogleCloudPlatform/pgadapter/issues/149)) ([6696531](https://github.com/GoogleCloudPlatform/pgadapter/commit/669653161974978618e9089dd5ac534b41cd74c5))
* handle errors if domain socket file is invalid ([#164](https://github.com/GoogleCloudPlatform/pgadapter/issues/164)) ([4a6d865](https://github.com/GoogleCloudPlatform/pgadapter/commit/4a6d865441f509dd19470c751e82f2d605dc4389))
* lower case single statement commands were not recognized ([#148](https://github.com/GoogleCloudPlatform/pgadapter/issues/148)) ([f069eaf](https://github.com/GoogleCloudPlatform/pgadapter/commit/f069eaf6f3e4823839b6841cc95f5bbbba946ec5))
* print version number at startup ([#142](https://github.com/GoogleCloudPlatform/pgadapter/issues/142)) ([9f4d230](https://github.com/GoogleCloudPlatform/pgadapter/commit/9f4d23063ca9bef6080c7617bded50d1607abbfd))
* send comments to the backend to support hints ([#170](https://github.com/GoogleCloudPlatform/pgadapter/issues/170)) ([f329578](https://github.com/GoogleCloudPlatform/pgadapter/commit/f3295786ddcb48e0dee6b390009c5cfde6f96ee7))
* split statement did not correctly parse escaped quotes ([#152](https://github.com/GoogleCloudPlatform/pgadapter/issues/152)) ([cfbec96](https://github.com/GoogleCloudPlatform/pgadapter/commit/cfbec96654a522cb6db776828a76c576e5421de9))
* terminate connection for invalid messages ([#154](https://github.com/GoogleCloudPlatform/pgadapter/issues/154)) ([6ed6266](https://github.com/GoogleCloudPlatform/pgadapter/commit/6ed6266ff7c625ccdd2824db2bf73fb76a512b83))
* use assembly instead of fat jar ([#145](https://github.com/GoogleCloudPlatform/pgadapter/issues/145)) ([dd8d3d1](https://github.com/GoogleCloudPlatform/pgadapter/commit/dd8d3d13ef2c388ca50dc572e9966af8d6c01f6b))


### Dependencies

* bump Spanner to 6.24 ([#155](https://github.com/GoogleCloudPlatform/pgadapter/issues/155)) ([836271e](https://github.com/GoogleCloudPlatform/pgadapter/commit/836271e3147e0a89734668bc5117640e7e3adc2a))
* bump Spanner to 6.25 ([#161](https://github.com/GoogleCloudPlatform/pgadapter/issues/161)) ([d66e0e6](https://github.com/GoogleCloudPlatform/pgadapter/commit/d66e0e612537e0245866c05dd5842ccef944edfa))
* bump Spanner to 6.25.5 ([#172](https://github.com/GoogleCloudPlatform/pgadapter/issues/172)) ([c986a25](https://github.com/GoogleCloudPlatform/pgadapter/commit/c986a25a184d1a3c9d617989bd1c94f966eecb00))


### Documentation

* add FAQ and DDL options documentation ([#171](https://github.com/GoogleCloudPlatform/pgadapter/issues/171)) ([e3016d1](https://github.com/GoogleCloudPlatform/pgadapter/commit/e3016d144e1a538e7bebae2666d7a2ad860af8b6))

### [0.4.2](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.4.1...v0.4.2) (2022-05-03)


### Dependencies

* bump PostgreSQL JDBC to 42.3.4 ([#138](https://github.com/GoogleCloudPlatform/pgadapter/issues/138)) ([9b67670](https://github.com/GoogleCloudPlatform/pgadapter/commit/9b676707f002dfed89f573039a1e83a8517cded0))
* bump Spanner to 6.23.3 ([#137](https://github.com/GoogleCloudPlatform/pgadapter/issues/137)) ([180b25c](https://github.com/GoogleCloudPlatform/pgadapter/commit/180b25c65b00c0ea10b92b121c46178c9c1d8006))

### [0.4.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.4.0...v0.4.1) (2022-05-02)


### Bug Fixes

* update documentation to reflect \c support ([#132](https://github.com/GoogleCloudPlatform/pgadapter/issues/132)) ([10798df](https://github.com/GoogleCloudPlatform/pgadapter/commit/10798dfe51cc61bba7bdc3919cdabb5edd4dce6e))

## [0.4.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.3.0...v0.4.0) (2022-04-29)


### Features

* all statement batching ([#108](https://github.com/GoogleCloudPlatform/pgadapter/issues/108)) ([1d88311](https://github.com/GoogleCloudPlatform/pgadapter/commit/1d88311b0622385499c718a24b8d2f295f6aa8bc))
* support connecting to different databases ([#121](https://github.com/GoogleCloudPlatform/pgadapter/issues/121)) ([2bc0355](https://github.com/GoogleCloudPlatform/pgadapter/commit/2bc03550a3b00f8f188733b1c1cdf101b813dbdc))
* support fetching rows in multiple steps ([#122](https://github.com/GoogleCloudPlatform/pgadapter/issues/122)) ([d5b76ca](https://github.com/GoogleCloudPlatform/pgadapter/commit/d5b76caab0f74330f9905560e35e4ff9f6197a3f))
* support more JDBC parameter types ([#118](https://github.com/GoogleCloudPlatform/pgadapter/issues/118)) ([21a7bd0](https://github.com/GoogleCloudPlatform/pgadapter/commit/21a7bd0a3e2d7df77270a83cec3a8bca5c321a15))
* support pgx in extended mode ([#82](https://github.com/GoogleCloudPlatform/pgadapter/issues/82)) ([1fbb35d](https://github.com/GoogleCloudPlatform/pgadapter/commit/1fbb35d929f9b6786852424b32b43da22dbf2262))


### Bug Fixes

* allow QueryMessage with empty query string ([#113](https://github.com/GoogleCloudPlatform/pgadapter/issues/113)) ([2a3f2eb](https://github.com/GoogleCloudPlatform/pgadapter/commit/2a3f2eb7cd16cc3c71ffc673544ca9e2baaba21c))
* invalid metadata command ([#124](https://github.com/GoogleCloudPlatform/pgadapter/issues/124)) ([4d2d37d](https://github.com/GoogleCloudPlatform/pgadapter/commit/4d2d37d34271f7404a468707ee18aa7971af092c))
* remember parameter types of parsed statement ([#114](https://github.com/GoogleCloudPlatform/pgadapter/issues/114)) ([8f0d477](https://github.com/GoogleCloudPlatform/pgadapter/commit/8f0d47785e04dc9db6ee275074777849f006d797))
* return EmptyQueryResponse for empty statements ([#126](https://github.com/GoogleCloudPlatform/pgadapter/issues/126)) ([77e7421](https://github.com/GoogleCloudPlatform/pgadapter/commit/77e7421958a7b8e06a231729aa3e3cf50fbf78b7))


### Documentation

* add Maven coordinates to README ([#111](https://github.com/GoogleCloudPlatform/pgadapter/issues/111)) ([3629b54](https://github.com/GoogleCloudPlatform/pgadapter/commit/3629b541ecb232b772d2f70c33d66b6055636300))
* udpate pom description ([#112](https://github.com/GoogleCloudPlatform/pgadapter/issues/112)) ([f7d05b2](https://github.com/GoogleCloudPlatform/pgadapter/commit/f7d05b2c355bbd4431b2babfa7db732db64c5b20))

## [0.3.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.2.1...v0.3.0) (2022-04-07)


### Features

* add support for DATE data type ([#88](https://github.com/GoogleCloudPlatform/pgadapter/issues/88)) ([56e2015](https://github.com/GoogleCloudPlatform/pgadapter/commit/56e2015a490b342c97c79b46b1443feb21021258))


### Performance Improvements

* reduce parsing of sql string ([#79](https://github.com/GoogleCloudPlatform/pgadapter/issues/79)) ([4c24ef9](https://github.com/GoogleCloudPlatform/pgadapter/commit/4c24ef9d06d0601d426ef97d51bd207c91fd148e))
* skip analyzeQuery for queries ([#80](https://github.com/GoogleCloudPlatform/pgadapter/issues/80)) ([98e430a](https://github.com/GoogleCloudPlatform/pgadapter/commit/98e430aa97ebfa7fe9987cad4c8316c57af09928))


### Documentation

* update README with instructions for running ([#97](https://github.com/GoogleCloudPlatform/pgadapter/issues/97)) ([bab6106](https://github.com/GoogleCloudPlatform/pgadapter/commit/bab6106aeface8bb19ef72896ded8d4131f79d7e))

### [0.2.1](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.2.0...v0.2.1) (2022-03-31)


### Bug Fixes

* handle null values in arrays ([#87](https://github.com/GoogleCloudPlatform/pgadapter/issues/87)) ([b469d7f](https://github.com/GoogleCloudPlatform/pgadapter/commit/b469d7f981e81d82d288c76ed11bf3db345bc3e4))


### Performance Improvements

* reduce logger overhead ([#78](https://github.com/GoogleCloudPlatform/pgadapter/issues/78)) ([8ba1004](https://github.com/GoogleCloudPlatform/pgadapter/commit/8ba1004a1e03c3fa190ed0ba76e53704b9fd8137))

## [0.2.0](https://github.com/GoogleCloudPlatform/pgadapter/compare/v0.1.0...v0.2.0) (2022-03-30)


### Features

* User agent header addition ([#46](https://github.com/GoogleCloudPlatform/pgadapter/issues/46)) ([9e891de](https://github.com/GoogleCloudPlatform/pgadapter/commit/9e891de3660e5b8059136b9ff4f7b40c5fe7ba81))


### Bug Fixes

* docker build command in GitHub Actions config ([#90](https://github.com/GoogleCloudPlatform/pgadapter/issues/90)) ([ec210ca](https://github.com/GoogleCloudPlatform/pgadapter/commit/ec210ca3ff8dd7e6882e5fb3e8c3988614900c53))
* handle connection failures better by returning an error response ([#67](https://github.com/GoogleCloudPlatform/pgadapter/issues/67)) ([c0bad6f](https://github.com/GoogleCloudPlatform/pgadapter/commit/c0bad6faf4a2870107801030d2f9188cfe2f4ba9))


### Performance Improvements

* reduce flushing the output stream ([#77](https://github.com/GoogleCloudPlatform/pgadapter/issues/77)) ([4871bc5](https://github.com/GoogleCloudPlatform/pgadapter/commit/4871bc52b7155734d716de2862ae154053f620e6))

## 0.1.0 (2022-03-18)


### Features

* Add Copy command parsing in QueryMessage and basic psql e2e test ([#43](https://github.com/GoogleCloudPlatform/pgadapter/issues/43)) ([184c00e](https://github.com/GoogleCloudPlatform/pgadapter/commit/184c00e6191521cb10bd518f97e5022e9c9e442a))
* Add support for multiple CopyData messages ([#40](https://github.com/GoogleCloudPlatform/pgadapter/issues/40)) ([24eeedc](https://github.com/GoogleCloudPlatform/pgadapter/commit/24eeedcbc979e7aff5c9db895fcd8f2f49f62eaf))
* add support incoming binary values ([#27](https://github.com/GoogleCloudPlatform/pgadapter/issues/27)) ([2ef7563](https://github.com/GoogleCloudPlatform/pgadapter/commit/2ef7563a059cc444d03031b7d9326755c3900fc4))
* COPY supports large files and streaming input from PostgreSQL ([#52](https://github.com/GoogleCloudPlatform/pgadapter/issues/52)) ([b773999](https://github.com/GoogleCloudPlatform/pgadapter/commit/b773999b0a89d6a13247348004803f062b201555))
* enable native JDBC connections ([#28](https://github.com/GoogleCloudPlatform/pgadapter/issues/28)) ([ceba433](https://github.com/GoogleCloudPlatform/pgadapter/commit/ceba43392b81a08602ebbca43b9bebf570c119ec))
* support JDBC metadata queries ([#58](https://github.com/GoogleCloudPlatform/pgadapter/issues/58)) ([021e131](https://github.com/GoogleCloudPlatform/pgadapter/commit/021e13124805df713f8e66e4e875721754b8e890))
* trigger release ([#63](https://github.com/GoogleCloudPlatform/pgadapter/issues/63)) ([62af37d](https://github.com/GoogleCloudPlatform/pgadapter/commit/62af37d727c1ea4238235a2a45cb5cb42107a12c))


### Bug Fixes

* add newly added view to expected result ([4ca4411](https://github.com/GoogleCloudPlatform/pgadapter/commit/4ca441186d934c710013a7ef25d26bb9c6bf84e4))
* add support for arrays in ResultSets ([#36](https://github.com/GoogleCloudPlatform/pgadapter/issues/36)) ([90bd661](https://github.com/GoogleCloudPlatform/pgadapter/commit/90bd66103ec0874ce3c2c3c81b910b023e9ebf09))
* CI integration tests ignored environment variable values ([#31](https://github.com/GoogleCloudPlatform/pgadapter/issues/31)) ([c37d2e4](https://github.com/GoogleCloudPlatform/pgadapter/commit/c37d2e4b38cfb14d24721b4ced3c96c783ae3d21))
* command should determine result type ([#29](https://github.com/GoogleCloudPlatform/pgadapter/issues/29)) ([1a39338](https://github.com/GoogleCloudPlatform/pgadapter/commit/1a39338e6febaf09f998cececbe5b979049c64e2))
* remove all GSQL headers ([#60](https://github.com/GoogleCloudPlatform/pgadapter/issues/60)) ([755592a](https://github.com/GoogleCloudPlatform/pgadapter/commit/755592a9ff16afded6c16e8bd49e4fdddcf1be04))
* return correct transaction status ([69c4017](https://github.com/GoogleCloudPlatform/pgadapter/commit/69c4017fb490101e5d14d2a8c0abe40d38c0e9a6))
* Statements with no results would return an error ([#57](https://github.com/GoogleCloudPlatform/pgadapter/issues/57)) ([398afbe](https://github.com/GoogleCloudPlatform/pgadapter/commit/398afbe237e47df9c3e28042c4031081214f0d07)), closes [#56](https://github.com/GoogleCloudPlatform/pgadapter/issues/56)
* support null parameters ([#35](https://github.com/GoogleCloudPlatform/pgadapter/issues/35)) ([4fde6c3](https://github.com/GoogleCloudPlatform/pgadapter/commit/4fde6c3261178802c56d2f575e9f2e15fe5b0721))
* Update Copy parser to handle ',' separated option list ([#49](https://github.com/GoogleCloudPlatform/pgadapter/issues/49)) ([7c6530f](https://github.com/GoogleCloudPlatform/pgadapter/commit/7c6530fd12d568aca2a1ff48b66adecd67955e2f))


### Dependencies

* bump Spanner client lib to 6.21 ([#54](https://github.com/GoogleCloudPlatform/pgadapter/issues/54)) ([020471b](https://github.com/GoogleCloudPlatform/pgadapter/commit/020471bc676d4ed7672c82edbc06bb867fd38cbb))
* upgrade jdbc to 2.5.6-pg-SNAPSHOT ([f3f0f87](https://github.com/GoogleCloudPlatform/pgadapter/commit/f3f0f87b1a4483f5246e857cc9ffdcdd871dd37b))
* upgrade jdbc to 2.5.7-pg-SNAPSHOT ([0f61776](https://github.com/GoogleCloudPlatform/pgadapter/commit/0f61776ac4f8eba5c7d6b2ab0178851fe17e58e5))
