# Changelog

## [1.1.0-rc.81](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.80...v1.1.0-rc.81) (2027-01-02)


### Dependencies

* **tools:** update module github.com/vektra/mockery/v3 to v3.10.0 ([#574](https://github.com/qvest-digital/mxl-k8s/issues/574)) ([019f16a](https://github.com/qvest-digital/mxl-k8s/commit/019f16adf9fd8de353c1d3af5248d6ae516a6d4e))

## [1.1.0-rc.80](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.79...v1.1.0-rc.80) (2026-12-29)


### Bug Fixes

* **gateway:** end audio batches where a producer commits ([#567](https://github.com/qvest-digital/mxl-k8s/issues/567)) ([0dcfaa3](https://github.com/qvest-digital/mxl-k8s/commit/0dcfaa352b2630fa818ccf24a8905ac5a0cb87c7))
* **gateway:** leave a ring replaced within a second ([#566](https://github.com/qvest-digital/mxl-k8s/issues/566)) ([66e6e10](https://github.com/qvest-digital/mxl-k8s/commit/66e6e1028c4352adec46c4b3c8dc7708eed1eba8))
* **merge:** give a late grain the skew budget in time ([#562](https://github.com/qvest-digital/mxl-k8s/issues/562)) ([c3a5370](https://github.com/qvest-digital/mxl-k8s/commit/c3a5370b8d46cedf230782a3ea061b6fd26b8fd7))
* **operator:** report all committed placements in fabric metrics ([#564](https://github.com/qvest-digital/mxl-k8s/issues/564)) ([d594267](https://github.com/qvest-digital/mxl-k8s/commit/d5942674bab83b0ca5745a61d2e2da3fec10765a))


### Miscellaneous

* **deps:** update alpine/kubectl:1.38.0 docker digest to 3aadfa9 ([#565](https://github.com/qvest-digital/mxl-k8s/issues/565)) ([884042f](https://github.com/qvest-digital/mxl-k8s/commit/884042f7f632c2e2d45777957e73acd97e355a73))

## [1.1.0-rc.79](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.78...v1.1.0-rc.79) (2026-12-28)


### Bug Fixes

* **mirror:** serve a reader whose mirror went again ([#560](https://github.com/qvest-digital/mxl-k8s/issues/560)) ([02ddbda](https://github.com/qvest-digital/mxl-k8s/commit/02ddbdac4dc45296260706bbf845534776d35e48))

## [1.1.0-rc.78](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.77...v1.1.0-rc.78) (2026-12-28)


### Bug Fixes

* **agent:** keep the mirror of a reader that opens it late ([#557](https://github.com/qvest-digital/mxl-k8s/issues/557)) ([0f5eda3](https://github.com/qvest-digital/mxl-k8s/commit/0f5eda33ec300e4ab442dcc02bda00227969a873))

## [1.1.0-rc.77](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.76...v1.1.0-rc.77) (2026-12-28)


### Bug Fixes

* **gateway:** keep mirrors through a repeated producer crash ([#554](https://github.com/qvest-digital/mxl-k8s/issues/554)) ([2580a94](https://github.com/qvest-digital/mxl-k8s/commit/2580a948b42e1c4022e362754dd78a6029436f0f))
* **gateway:** keep readers on the ring whose origin appears ([#556](https://github.com/qvest-digital/mxl-k8s/issues/556)) ([f22f430](https://github.com/qvest-digital/mxl-k8s/commit/f22f43017838dd255353d2affc80e8cbee1c755a))

## [1.1.0-rc.76](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.75...v1.1.0-rc.76) (2026-12-27)


### Bug Fixes

* **gateway:** send the last samples of a stopped audio producer ([#552](https://github.com/qvest-digital/mxl-k8s/issues/552)) ([5c24e6e](https://github.com/qvest-digital/mxl-k8s/commit/5c24e6e59d0fdd70e9d61d6e01044e089c230028))

## [1.1.0-rc.75](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.74...v1.1.0-rc.75) (2026-12-27)


### Bug Fixes

* **agent:** claim Origin soon after a producer takes a mirror copy ([#548](https://github.com/qvest-digital/mxl-k8s/issues/548)) ([37c27ca](https://github.com/qvest-digital/mxl-k8s/commit/37c27cac726bb482bbb586516d46556053cbd591))
* **gateway:** attach a flow's mirrors side by side ([#551](https://github.com/qvest-digital/mxl-k8s/issues/551)) ([a9af897](https://github.com/qvest-digital/mxl-k8s/commit/a9af897a59020c53b79a6db6ab6b99d431a02da0))

## [1.1.0-rc.74](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.73...v1.1.0-rc.74) (2026-12-27)


### Bug Fixes

* **gateway:** commit the new part of overlapping audio runs ([#544](https://github.com/qvest-digital/mxl-k8s/issues/544)) ([16bd83f](https://github.com/qvest-digital/mxl-k8s/commit/16bd83f586b5c1b4651941b6ea1bd55af316bec3))
* **gateway:** keep the signal in merged audio beside zeros ([#547](https://github.com/qvest-digital/mxl-k8s/issues/547)) ([687dded](https://github.com/qvest-digital/mxl-k8s/commit/687dded945d31db77e433f5757b23bd47ec04682))
* **gateway:** send audio written before a target connected ([#546](https://github.com/qvest-digital/mxl-k8s/issues/546)) ([3ed2fe1](https://github.com/qvest-digital/mxl-k8s/commit/3ed2fe157429f8ad3681bc29943dc39003c37858))

## [1.1.0-rc.73](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.72...v1.1.0-rc.73) (2026-12-26)


### Bug Fixes

* **api:** reject a skewBudget that is not a duration ([#540](https://github.com/qvest-digital/mxl-k8s/issues/540)) ([a38838c](https://github.com/qvest-digital/mxl-k8s/commit/a38838c2b49fd270133527f751e3397189ecdb2c))
* **gateway:** keep a copy's owner while its flow has no origin ([#542](https://github.com/qvest-digital/mxl-k8s/issues/542)) ([315ca76](https://github.com/qvest-digital/mxl-k8s/commit/315ca76652dff0f287a59375d7db5d14bd0def8e))

## [1.1.0-rc.72](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.71...v1.1.0-rc.72) (2026-12-26)


### Bug Fixes

* **gateway:** replace flow copies another uid created ([#537](https://github.com/qvest-digital/mxl-k8s/issues/537)) ([bb8eca1](https://github.com/qvest-digital/mxl-k8s/commit/bb8eca11450426d124c9351bfb030b39df9b76f3))


### Dependencies

* **go-mxl:** update go-mxl to v1.1.0-rc.23 ([#535](https://github.com/qvest-digital/mxl-k8s/issues/535)) ([e74563e](https://github.com/qvest-digital/mxl-k8s/commit/e74563eb06aef6eb3f8ce82d19dd521b3dfbe664))

## [1.1.0-rc.71](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.70...v1.1.0-rc.71) (2026-12-26)


### Bug Fixes

* **agent:** ask again when a first mirror request hits an API error ([#531](https://github.com/qvest-digital/mxl-k8s/issues/531)) ([a19337a](https://github.com/qvest-digital/mxl-k8s/commit/a19337a61472cc1501a9da1b6e108611fe34b2a3))
* **gateway:** give a held flow to its producer's uid alone ([#536](https://github.com/qvest-digital/mxl-k8s/issues/536)) ([1025f7f](https://github.com/qvest-digital/mxl-k8s/commit/1025f7f249cbc1d01ee35f652c83c287a8b4d1de))
* **gateway:** let a producer of any uid take over a held flow ([#533](https://github.com/qvest-digital/mxl-k8s/issues/533)) ([a08d3f7](https://github.com/qvest-digital/mxl-k8s/commit/a08d3f70a1fba4ba361eb2fd43338ae5449a7385))

## [1.1.0-rc.70](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.69...v1.1.0-rc.70) (2026-12-25)


### Features

* **mxlnode:** allow satellite cluster/host configuration ([#515](https://github.com/qvest-digital/mxl-k8s/issues/515)) ([9ccad4a](https://github.com/qvest-digital/mxl-k8s/commit/9ccad4ae1552292116380b5e29cb180d1608e2cf))


### Bug Fixes

* **agent:** retry mirrors refused before gateway is up ([#528](https://github.com/qvest-digital/mxl-k8s/issues/528)) ([05ebe58](https://github.com/qvest-digital/mxl-k8s/commit/05ebe586f0cd82dede48b95051fe8aa6d13dbbd7))
* **chart:** remove leftover flow directories on uninstall ([#520](https://github.com/qvest-digital/mxl-k8s/issues/520)) ([9b3bb84](https://github.com/qvest-digital/mxl-k8s/commit/9b3bb845378ccc92dee3f2e8178d77cccf7d81b5))
* **operator:** patch the MxlNode status instead of updating it ([#513](https://github.com/qvest-digital/mxl-k8s/issues/513)) ([5668b9f](https://github.com/qvest-digital/mxl-k8s/commit/5668b9fd9d9a92b03ac2748eb5d942ed4a07f34b))


### Dependencies

* **tools:** update ci tool versions ([#516](https://github.com/qvest-digital/mxl-k8s/issues/516)) ([2fff9e6](https://github.com/qvest-digital/mxl-k8s/commit/2fff9e67d74f1cad5cbe7964f20f2840ef629c5d))


### Continuous Integration

* **renovate:** track the kind monitoring chart version ([#521](https://github.com/qvest-digital/mxl-k8s/issues/521)) ([1936945](https://github.com/qvest-digital/mxl-k8s/commit/19369454999c2ce48deb0ac5578d5429ead34622))


### Miscellaneous

* **deps:** update alpine/kubectl docker tag to v1.38.0 ([#519](https://github.com/qvest-digital/mxl-k8s/issues/519)) ([8b221a6](https://github.com/qvest-digital/mxl-k8s/commit/8b221a6d0a1917d185f6b47ec5336e5a69e0d529))

## [1.1.0-rc.69](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.68...v1.1.0-rc.69) (2026-12-17)


### Features

* **mxlnode:** replace Node with MXLNode to prepare for multi-cluster MX ([#510](https://github.com/qvest-digital/mxl-k8s/issues/510)) ([b1c722e](https://github.com/qvest-digital/mxl-k8s/commit/b1c722e63239df47baa9cc3afdd00440bc19e6ac))


### Dependencies

* **gomod:** update go modules ([#448](https://github.com/qvest-digital/mxl-k8s/issues/448)) ([decff99](https://github.com/qvest-digital/mxl-k8s/commit/decff9924ba26a20ca7df9309a38639f5e5087c1))
* **tools:** update ci tool versions ([#444](https://github.com/qvest-digital/mxl-k8s/issues/444)) ([3458997](https://github.com/qvest-digital/mxl-k8s/commit/34589971405faa7a4d3de099c45a17b6590703ca))


### Continuous Integration

* **renovate:** run go mod tidy after Go module updates ([#512](https://github.com/qvest-digital/mxl-k8s/issues/512)) ([87c3665](https://github.com/qvest-digital/mxl-k8s/commit/87c3665f5e542563697f5702bbe2a2cdb3071c98))

## [1.1.0-rc.68](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.67...v1.1.0-rc.68) (2026-12-16)


### Dependencies

* **go-mxl:** update go-mxl to v1.1.0-rc.22 ([697bf2a](https://github.com/qvest-digital/mxl-k8s/commit/697bf2a96530e1f7793620e167d9b379cef52e42))
* **gomod:** update golang.org/x/net to v0.64.0 for CVE-2026-97044 ([697bf2a](https://github.com/qvest-digital/mxl-k8s/commit/697bf2a96530e1f7793620e167d9b379cef52e42))


### Miscellaneous

* **deps:** update alpine/kubectl docker tag to v1.37.4 ([#489](https://github.com/qvest-digital/mxl-k8s/issues/489)) ([c167c2b](https://github.com/qvest-digital/mxl-k8s/commit/c167c2b179b3c18018b0af227bef436976fd44f6))

## [1.1.0-rc.67](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.66...v1.1.0-rc.67) (2026-12-16)


### Dependencies

* **go-mxl:** update go-mxl to v1.1.0-rc.21 ([#505](https://github.com/qvest-digital/mxl-k8s/issues/505)) ([cc38ce8](https://github.com/qvest-digital/mxl-k8s/commit/cc38ce89b827a6bbb6ff2f4a9c95f23eb983d80b))

## [1.1.0-rc.66](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.65...v1.1.0-rc.66) (2026-12-13)


### Features

* **exporter:** report a flow's data file inode ([8756322](https://github.com/qvest-digital/mxl-k8s/commit/8756322f42e2430c59aa40dd842c109097cb8ae3))


### Bug Fixes

* **exporter:** reopen a flow reader whose data file was recreated ([8756322](https://github.com/qvest-digital/mxl-k8s/commit/8756322f42e2430c59aa40dd842c109097cb8ae3))

## [1.1.0-rc.65](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.64...v1.1.0-rc.65) (2026-12-10)


### Build System

* ship license texts of compiled Go modules ([#497](https://github.com/qvest-digital/mxl-k8s/issues/497)) ([488880b](https://github.com/qvest-digital/mxl-k8s/commit/488880be9b4f984f6f1d2db80cc7ca4bf397c4c0))

## [1.1.0-rc.64](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.63...v1.1.0-rc.64) (2026-12-10)


### Dependencies

* **image:** upgrade glibc, openssl and shadow in the runtime images ([#498](https://github.com/qvest-digital/mxl-k8s/issues/498)) ([3a93d0e](https://github.com/qvest-digital/mxl-k8s/commit/3a93d0ee3feb5a6c001ef7c7b8408fd4f6e24048))

## [1.1.0-rc.63](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.62...v1.1.0-rc.63) (2026-12-03)


### Dependencies

* **gomod:** update golang.org/x/net to v0.62.0 ([#493](https://github.com/qvest-digital/mxl-k8s/issues/493)) ([fc3537e](https://github.com/qvest-digital/mxl-k8s/commit/fc3537eaa5cb6b3e1abc11a32931e30ebfe6b6dc))
* **image:** upgrade libzstd1 in the debian runtime images ([#492](https://github.com/qvest-digital/mxl-k8s/issues/492)) ([498ecb3](https://github.com/qvest-digital/mxl-k8s/commit/498ecb3f439a5547f355bbbe402001bf830501ce))


### Continuous Integration

* add SBOM and Trivy vulnerability gate to image builds ([#490](https://github.com/qvest-digital/mxl-k8s/issues/490)) ([ec19899](https://github.com/qvest-digital/mxl-k8s/commit/ec198990efb02173ec6b717dd31cb460374bb878))
* refresh the OS package layers once a day ([#494](https://github.com/qvest-digital/mxl-k8s/issues/494)) ([40e9006](https://github.com/qvest-digital/mxl-k8s/commit/40e9006975f62d136e896b8f4adcfd13c12d1216))

## [1.1.0-rc.62](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.61...v1.1.0-rc.62) (2026-11-26)


### Features

* **agent:** make the domain directory mode configurable ([#488](https://github.com/qvest-digital/mxl-k8s/issues/488)) ([d9c686f](https://github.com/qvest-digital/mxl-k8s/commit/d9c686fbcdfe7fe9f3099f86be68b9db93f19a76))


### Bug Fixes

* **chart:** pull the predelete guard from an image that still exists ([#486](https://github.com/qvest-digital/mxl-k8s/issues/486)) ([77713ad](https://github.com/qvest-digital/mxl-k8s/commit/77713ad31cd2a81f6a5a2f9b04f6e8c14cdc7a46))

## [1.1.0-rc.61](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.60...v1.1.0-rc.61) (2026-11-24)


### ⚠ BREAKING CHANGES

* **api:** MxlFlowMirror status drops targetInfo, lastGrainAt and lastSentAt; every gateway, agent and operator must run 1.1.0-rc.60 or later before upgrading, as the API server rejects a write naming them.

### Features

* **api:** remove the deprecated MxlFlowMirror status fields ([#480](https://github.com/qvest-digital/mxl-k8s/issues/480)) ([3104557](https://github.com/qvest-digital/mxl-k8s/commit/3104557ac7ab11175ffb0034bfb210f4546075d4))

## [1.1.0-rc.60](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.59...v1.1.0-rc.60) (2026-11-24)


### ⚠ BREAKING CHANGES

* **gateway:** MxlFlowMirror status.targetInfo, lastGrainAt and lastSentAt are deprecated and no longer populated; read MxlFlowMirrorTarget and the mirror heartbeat Leases, and run every gateway and agent on 1.1.0-rc.57 or later before upgrading.

### Features

* **gateway:** stop writing and reading the legacy mirror status fields ([#479](https://github.com/qvest-digital/mxl-k8s/issues/479)) ([48576aa](https://github.com/qvest-digital/mxl-k8s/commit/48576aa48575fc86013b7d3c57231db197906c91))

## [1.1.0-rc.59](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.58...v1.1.0-rc.59) (2026-11-24)


### Bug Fixes

* **exporter:** label mirror heartbeats by mirror_namespace ([28b7ad5](https://github.com/qvest-digital/mxl-k8s/commit/28b7ad5d5c963e8b6a0c311696dec7601d720e44))
* **gateway:** end a target's fill with its entry, counted per target ([28b7ad5](https://github.com/qvest-digital/mxl-k8s/commit/28b7ad5d5c963e8b6a0c311696dec7601d720e44))
* **gateway:** keep a placeholder's marker off a copy a target filled ([28b7ad5](https://github.com/qvest-digital/mxl-k8s/commit/28b7ad5d5c963e8b6a0c311696dec7601d720e44))

## [1.1.0-rc.58](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.57...v1.1.0-rc.58) (2026-11-24)


### Features

* **exporter:** report mirror heartbeat age per side ([#477](https://github.com/qvest-digital/mxl-k8s/issues/477)) ([08ed4e0](https://github.com/qvest-digital/mxl-k8s/commit/08ed4e06875a5b749f2a2328c90f22f16b6e179c))


### Bug Fixes

* **agent:** remove a location once its flow directory is gone ([#477](https://github.com/qvest-digital/mxl-k8s/issues/477)) ([08ed4e0](https://github.com/qvest-digital/mxl-k8s/commit/08ed4e06875a5b749f2a2328c90f22f16b6e179c))


### Performance

* **agent:** refresh lastObserved every 5 minutes, not every rescan ([#477](https://github.com/qvest-digital/mxl-k8s/issues/477)) ([08ed4e0](https://github.com/qvest-digital/mxl-k8s/commit/08ed4e06875a5b749f2a2328c90f22f16b6e179c))

## [1.1.0-rc.57](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.56...v1.1.0-rc.57) (2026-11-24)


### Features

* **api:** add MxlFlowMirrorTarget and mirror heartbeat Lease names ([efd7adb](https://github.com/qvest-digital/mxl-k8s/commit/efd7adb1d9accad6e2bcceb71d920d4d0a945cf0))
* **gateway:** publish target descriptors in MxlFlowMirrorTarget ([efd7adb](https://github.com/qvest-digital/mxl-k8s/commit/efd7adb1d9accad6e2bcceb71d920d4d0a945cf0))
* **gateway:** renew mirror heartbeats in Leases instead of the status ([efd7adb](https://github.com/qvest-digital/mxl-k8s/commit/efd7adb1d9accad6e2bcceb71d920d4d0a945cf0))


### Bug Fixes

* **gateway:** keep transition times and back off failed status writes ([438b7f4](https://github.com/qvest-digital/mxl-k8s/commit/438b7f43c29c7dbc4ae1d84952e5631b3701e761))
* **operator:** skip no-op MxlFlowMirror condition applies ([438b7f4](https://github.com/qvest-digital/mxl-k8s/commit/438b7f43c29c7dbc4ae1d84952e5631b3701e761))

## [1.1.0-rc.56](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.55...v1.1.0-rc.56) (2026-11-22)


### Bug Fixes

* **agent:** retry a mirror request a terminating mirror refused ([#472](https://github.com/qvest-digital/mxl-k8s/issues/472)) ([b9a61ec](https://github.com/qvest-digital/mxl-k8s/commit/b9a61ecd9f8a8e0d56ca078ac1418702615a1faa))
* **gateway:** treat NotFound on finalizer removal as completed teardown ([#471](https://github.com/qvest-digital/mxl-k8s/issues/471)) ([7bf2155](https://github.com/qvest-digital/mxl-k8s/commit/7bf2155e2380728de503a8a68c7b7a7e62e56320))

## [1.1.0-rc.55](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.54...v1.1.0-rc.55) (2026-11-22)


### Features

* **api:** name the poisoned refuse reason of an mxlfs move ([#464](https://github.com/qvest-digital/mxl-k8s/issues/464)) ([7c75db9](https://github.com/qvest-digital/mxl-k8s/commit/7c75db945b23fcccd9402b67c8d5c03cf9ad57ef))
* **api:** read the mxlfs counters of waits for missing flows ([#464](https://github.com/qvest-digital/mxl-k8s/issues/464)) ([7c75db9](https://github.com/qvest-digital/mxl-k8s/commit/7c75db945b23fcccd9402b67c8d5c03cf9ad57ef))
* **api:** tell an mxlfs view from a missing capability ([#464](https://github.com/qvest-digital/mxl-k8s/issues/464)) ([7c75db9](https://github.com/qvest-digital/mxl-k8s/commit/7c75db945b23fcccd9402b67c8d5c03cf9ad57ef))
* **exporter:** export the mxlfs counters of waits for missing flows ([#465](https://github.com/qvest-digital/mxl-k8s/issues/465)) ([7ac59ef](https://github.com/qvest-digital/mxl-k8s/commit/7ac59efeb37711ebef992bd021dd38c412ebb185))


### Bug Fixes

* **exporter:** export the poisoned refusals of mxlfs moves ([#465](https://github.com/qvest-digital/mxl-k8s/issues/465)) ([7ac59ef](https://github.com/qvest-digital/mxl-k8s/commit/7ac59efeb37711ebef992bd021dd38c412ebb185))
* **gateway:** stop reading an mxlfs view's EPERM as missing CAP_SYS_NICE ([#465](https://github.com/qvest-digital/mxl-k8s/issues/465)) ([7ac59ef](https://github.com/qvest-digital/mxl-k8s/commit/7ac59efeb37711ebef992bd021dd38c412ebb185))
* **operator:** bind a receiver of a valid redundancy set's output ([#467](https://github.com/qvest-digital/mxl-k8s/issues/467)) ([7fd1ed2](https://github.com/qvest-digital/mxl-k8s/commit/7fd1ed2e6839862cd57002cde353d959696f020c))
* **operator:** bind a receiver read where its flow is produced ([#467](https://github.com/qvest-digital/mxl-k8s/issues/467)) ([7fd1ed2](https://github.com/qvest-digital/mxl-k8s/commit/7fd1ed2e6839862cd57002cde353d959696f020c))


### Code Refactoring

* **agent:** mirror the rc.9 flags field of struct mxlfs_wanted_req ([#465](https://github.com/qvest-digital/mxl-k8s/issues/465)) ([7ac59ef](https://github.com/qvest-digital/mxl-k8s/commit/7ac59efeb37711ebef992bd021dd38c412ebb185))

## [1.1.0-rc.54](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.53...v1.1.0-rc.54) (2026-11-20)


### Bug Fixes

* **agent:** bound and dedupe the handling of wanted flows ([#459](https://github.com/qvest-digital/mxl-k8s/issues/459)) ([bb2a890](https://github.com/qvest-digital/mxl-k8s/commit/bb2a8906a377a1316b48b1ccd5704c2f8c8f0225))
* **agent:** give pod lookups and mirror requests an API budget ([#462](https://github.com/qvest-digital/mxl-k8s/issues/462)) ([3431278](https://github.com/qvest-digital/mxl-k8s/commit/3431278e4c138e4ab96ad7907aa7a9456b8a0a77))
* **gateway:** keep a merged page off a gap under its sent part ([#463](https://github.com/qvest-digital/mxl-k8s/issues/463)) ([37e2398](https://github.com/qvest-digital/mxl-k8s/commit/37e2398ba2e5278e5c82f2ded6781c13f698a11f))
* **gateway:** keep a merged page off a short gap under its published part ([37e2398](https://github.com/qvest-digital/mxl-k8s/commit/37e2398ba2e5278e5c82f2ded6781c13f698a11f))
* **gateway:** serve merged audio around a zero run shorter than 1 ms ([#460](https://github.com/qvest-digital/mxl-k8s/issues/460)) ([aee1b84](https://github.com/qvest-digital/mxl-k8s/commit/aee1b84952ce78f87edc6ed95e8b574f85415edd))

## [1.1.0-rc.53](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.52...v1.1.0-rc.53) (2026-11-20)


### Features

* **api:** add mxlfs.Listed to find a flow without a lookup ([7001af2](https://github.com/qvest-digital/mxl-k8s/commit/7001af2d90b1ef9e0c633fc3262d3bda2bcc056f))
* **chart:** wait for kernel modules loaded after the pods start ([#454](https://github.com/qvest-digital/mxl-k8s/issues/454)) ([09450de](https://github.com/qvest-digital/mxl-k8s/commit/09450de8e254adad9e2818fd4d15047165991492))


### Bug Fixes

* **agent,gateway,exporter:** list a flow before looking it up by name ([7001af2](https://github.com/qvest-digital/mxl-k8s/commit/7001af2d90b1ef9e0c633fc3262d3bda2bcc056f))
* **agent:** handle each flow's events apart from the others ([#458](https://github.com/qvest-digital/mxl-k8s/issues/458)) ([8b518ec](https://github.com/qvest-digital/mxl-k8s/commit/8b518ece33ecf2794da105dd7f8236cd11e773fd))

## [1.1.0-rc.52](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.51...v1.1.0-rc.52) (2026-11-19)


### Bug Fixes

* **gateway:** serve merged audio around a member's zero-filled gap ([#453](https://github.com/qvest-digital/mxl-k8s/issues/453)) ([d3ed530](https://github.com/qvest-digital/mxl-k8s/commit/d3ed5301a053fdfa44a09e0aa3f59605cc4cd0f8))
* **operator:** count only serving redundancy sets as an output's owner ([#452](https://github.com/qvest-digital/mxl-k8s/issues/452)) ([11fd4df](https://github.com/qvest-digital/mxl-k8s/commit/11fd4df9601cc4c10bd011e812b7c58faecf8c60))
* **operator:** hand a flow's id over to a redundancy set at once ([#450](https://github.com/qvest-digital/mxl-k8s/issues/450)) ([5548f3a](https://github.com/qvest-digital/mxl-k8s/commit/5548f3a47436d68fd4789c1e2faa92bf52f190f0))

## [1.1.0-rc.51](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.50...v1.1.0-rc.51) (2026-11-14)


### Bug Fixes

* **gateway:** follow a merge member's head while no mirror reports it ([#445](https://github.com/qvest-digital/mxl-k8s/issues/445)) ([e335625](https://github.com/qvest-digital/mxl-k8s/commit/e3356254b1fa48e345ab7778ff51c9dc8ea9e8a6))
* **gateway:** hold a reported mirror's advance however long it was quiet ([#447](https://github.com/qvest-digital/mxl-k8s/issues/447)) ([c7566e5](https://github.com/qvest-digital/mxl-k8s/commit/c7566e54aad1ad995634f71777301ff8a5cebf21))


### Dependencies

* **gomod:** update go modules ([#336](https://github.com/qvest-digital/mxl-k8s/issues/336)) ([7e3f1f3](https://github.com/qvest-digital/mxl-k8s/commit/7e3f1f3a35adf3274ef56a048ddb133a6dbf1413))
* **tools:** update module sigs.k8s.io/controller-tools to v0.22.0 ([#325](https://github.com/qvest-digital/mxl-k8s/issues/325)) ([d1f0d08](https://github.com/qvest-digital/mxl-k8s/commit/d1f0d08ba48cd6c18853989ba4497798bdab2389))

## [1.1.0-rc.50](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.49...v1.1.0-rc.50) (2026-11-13)


### Dependencies

* **go-mxl:** update go-mxl to v1.1.0-rc.15 ([#441](https://github.com/qvest-digital/mxl-k8s/issues/441)) ([a6f1356](https://github.com/qvest-digital/mxl-k8s/commit/a6f135609740738802408e14ea394b7681b92982))

## [1.1.0-rc.49](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.48...v1.1.0-rc.49) (2026-11-09)


### Bug Fixes

* **agent:** restart the release delay while a ring cannot be read ([#436](https://github.com/qvest-digital/mxl-k8s/issues/436)) ([b59f197](https://github.com/qvest-digital/mxl-k8s/commit/b59f1974ab1d49dfad0216329bd7b6bf99cb8457))


### Dependencies

* **go-mxl:** update go-mxl to v1.1.0-rc.14 ([#438](https://github.com/qvest-digital/mxl-k8s/issues/438)) ([60a8461](https://github.com/qvest-digital/mxl-k8s/commit/60a84613b6e8ec59bbcec7b106c33a03ebe844d2))

## [1.1.0-rc.48](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.47...v1.1.0-rc.48) (2026-11-07)


### Features

* **agent:** add NUMA placement modes and the flow release loop ([c0efd3e](https://github.com/qvest-digital/mxl-k8s/commit/c0efd3e694533e23770c07d5c26abf64d1074340))
* **api:** mirror the NUMA ioctls of the mxlfs uapi ([c0efd3e](https://github.com/qvest-digital/mxl-k8s/commit/c0efd3e694533e23770c07d5c26abf64d1074340))
* **chart:** configure NUMA placement and its metrics ([c0efd3e](https://github.com/qvest-digital/mxl-k8s/commit/c0efd3e694533e23770c07d5c26abf64d1074340))
* **exporter:** export the mxlfs NUMA counters ([c0efd3e](https://github.com/qvest-digital/mxl-k8s/commit/c0efd3e694533e23770c07d5c26abf64d1074340))
* **gateway:** hold and place mirrored rings on the NICs' NUMA node ([c0efd3e](https://github.com/qvest-digital/mxl-k8s/commit/c0efd3e694533e23770c07d5c26abf64d1074340))

## [1.1.0-rc.47](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.46...v1.1.0-rc.47) (2026-11-07)


### Features

* **agent:** mount mxlfs domains with a numa_node= option ([#433](https://github.com/qvest-digital/mxl-k8s/issues/433)) ([6c8ed47](https://github.com/qvest-digital/mxl-k8s/commit/6c8ed47b452eb8b8482210db9b1aa07ee0fd08ac))
* **chart:** show mirrors' replication counts on the fabric dashboard ([#429](https://github.com/qvest-digital/mxl-k8s/issues/429)) ([3517f6f](https://github.com/qvest-digital/mxl-k8s/commit/3517f6feaa9797a083ac650c29eb36bd2401a950))
* **gateway:** record mirrors through libmxl-monitoring ([#429](https://github.com/qvest-digital/mxl-k8s/issues/429)) ([3517f6f](https://github.com/qvest-digital/mxl-k8s/commit/3517f6feaa9797a083ac650c29eb36bd2401a950))

## [1.1.0-rc.46](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.45...v1.1.0-rc.46) (2026-11-06)


### Features

* **chart:** ship an MXL Fabric dashboard ([#426](https://github.com/qvest-digital/mxl-k8s/issues/426)) ([4518468](https://github.com/qvest-digital/mxl-k8s/commit/45184688785312167b686df73a09673f2a0822ff))
* **gateway:** export fabric ports, links and link counters ([#426](https://github.com/qvest-digital/mxl-k8s/issues/426)) ([4518468](https://github.com/qvest-digital/mxl-k8s/commit/45184688785312167b686df73a09673f2a0822ff))
* **operator:** export placement policy, budgets and mirror state ([#426](https://github.com/qvest-digital/mxl-k8s/issues/426)) ([4518468](https://github.com/qvest-digital/mxl-k8s/commit/45184688785312167b686df73a09673f2a0822ff))


### Bug Fixes

* **operator:** retry a placement patch that lost to a concurrent write ([#427](https://github.com/qvest-digital/mxl-k8s/issues/427)) ([3c142dd](https://github.com/qvest-digital/mxl-k8s/commit/3c142dd4c0394678619df3848e6d172f18ec8651))
* **operator:** time only mirrors created since the placement start ([#427](https://github.com/qvest-digital/mxl-k8s/issues/427)) ([3c142dd](https://github.com/qvest-digital/mxl-k8s/commit/3c142dd4c0394678619df3848e6d172f18ec8651))

## [1.1.0-rc.45](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.44...v1.1.0-rc.45) (2026-11-06)


### Features

* **api:** describe fabric ports, flow rates and mirror placement ([#423](https://github.com/qvest-digital/mxl-k8s/issues/423)) ([f7ff416](https://github.com/qvest-digital/mxl-k8s/commit/f7ff41606c18eaf738e6fb4b0e58aedf65aa6ae0))
* **chart:** expose fabric placement settings ([#424](https://github.com/qvest-digital/mxl-k8s/issues/424)) ([ff1ffa8](https://github.com/qvest-digital/mxl-k8s/commit/ff1ffa8dbc8564127ad9cc983069cd7dd7e75631))
* **gateway:** bind each mirror to its placed fabric interface ([#424](https://github.com/qvest-digital/mxl-k8s/issues/424)) ([ff1ffa8](https://github.com/qvest-digital/mxl-k8s/commit/ff1ffa8dbc8564127ad9cc983069cd7dd7e75631))
* **operator:** place each mirror on a fabric interface pair ([#424](https://github.com/qvest-digital/mxl-k8s/issues/424)) ([ff1ffa8](https://github.com/qvest-digital/mxl-k8s/commit/ff1ffa8dbc8564127ad9cc983069cd7dd7e75631))
* **operator:** report whether redundancy members share an interface ([#424](https://github.com/qvest-digital/mxl-k8s/issues/424)) ([ff1ffa8](https://github.com/qvest-digital/mxl-k8s/commit/ff1ffa8dbc8564127ad9cc983069cd7dd7e75631))

## [1.1.0-rc.44](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.43...v1.1.0-rc.44) (2026-11-05)


### Features

* **agent:** mount mxlfs domains with the huge= option mxlfs.huge names ([#420](https://github.com/qvest-digital/mxl-k8s/issues/420)) ([3f19142](https://github.com/qvest-digital/mxl-k8s/commit/3f1914241d385015ec98cf5b014414605d0428f9))


### Bug Fixes

* **agent:** do not claim Origin for a flow only mxl-k8s writes ([#416](https://github.com/qvest-digital/mxl-k8s/issues/416)) ([93b202c](https://github.com/qvest-digital/mxl-k8s/commit/93b202c5cd37f1f02ea08f274d30b905a457983d))
* **agent:** publish no Stale location for a node the flow does not list ([#416](https://github.com/qvest-digital/mxl-k8s/issues/416)) ([93b202c](https://github.com/qvest-digital/mxl-k8s/commit/93b202c5cd37f1f02ea08f274d30b905a457983d))
* **gateway:** keep the marker while a placeholder is replaced ([#416](https://github.com/qvest-digital/mxl-k8s/issues/416)) ([93b202c](https://github.com/qvest-digital/mxl-k8s/commit/93b202c5cd37f1f02ea08f274d30b905a457983d))

## [1.1.0-rc.43](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.42...v1.1.0-rc.43) (2026-11-05)


### ⚠ BREAKING CHANGES

* **gateway:** the gateway rejects --pacing-fraction, --pacing-chunks and --grains-in-flight, and the chart drops gateway.flags.pacingFraction, gateway.flags.pacingChunks and gateway.flags.grainsInFlight. The gateway no longer exports mxl_gateway_mirror_transfers_posted_total, mxl_gateway_mirror_transfers_in_flight, mxl_gateway_mirror_transfers_torn_total and mxl_gateway_mirror_accounting_errors_total, and mxl_gateway_mirror_transfers_total drops the outcomes failed and skipped. mxl_gateway_mirror_source_unsent_grains_total no longer reports reason="invalid": an invalid grain is sent as its header, and the target's mxl_gateway_mirror_target_invalid_grains_total{reason="invalid_from_source"} counts it. During a rolling upgrade from 1.1.0-rc.42, audio batches from a source gateway not yet upgraded into an upgraded target are rejected when the producer's sync hint is below 10 ms of samples, until both gateways run this version.

### Features

* **api:** add batch size hints to MxlFlow and MxlFlowMirror status ([#418](https://github.com/qvest-digital/mxl-k8s/issues/418)) ([6bd511b](https://github.com/qvest-digital/mxl-k8s/commit/6bd511bc2bb217333a9e0609a5b5f68a8ab3af17))
* **gateway:** create a mirror's copy with the producer's batch hints ([#415](https://github.com/qvest-digital/mxl-k8s/issues/415)) ([2fc6b5e](https://github.com/qvest-digital/mxl-k8s/commit/2fc6b5ef05e9c4f82b61b0c1602890d0d8232df7))


### Bug Fixes

* **gateway:** follow a repointed mirror's source on the target ([#413](https://github.com/qvest-digital/mxl-k8s/issues/413)) ([b9f32f0](https://github.com/qvest-digital/mxl-k8s/commit/b9f32f0af32343d296d2a16bb5244bfb53cad78e))
* **gateway:** keep 64 receives posted at every target ([#415](https://github.com/qvest-digital/mxl-k8s/issues/415)) ([2fc6b5e](https://github.com/qvest-digital/mxl-k8s/commit/2fc6b5ef05e9c4f82b61b0c1602890d0d8232df7))
* **gateway:** poll the target again as soon as a blocking read times out ([#415](https://github.com/qvest-digital/mxl-k8s/issues/415)) ([2fc6b5e](https://github.com/qvest-digital/mxl-k8s/commit/2fc6b5ef05e9c4f82b61b0c1602890d0d8232df7))


### Code Refactoring

* **gateway:** one initiator per mirror, one transfer in flight ([#415](https://github.com/qvest-digital/mxl-k8s/issues/415)) ([2fc6b5e](https://github.com/qvest-digital/mxl-k8s/commit/2fc6b5ef05e9c4f82b61b0c1602890d0d8232df7))

## [1.1.0-rc.42](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.41...v1.1.0-rc.42) (2026-11-01)


### Bug Fixes

* **gateway:** offer audio batches once and drop sample-loop stall caps ([15a9717](https://github.com/qvest-digital/mxl-k8s/commit/15a971769c43e61b803febccfbdb388a30b573b4))

## [1.1.0-rc.41](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.40...v1.1.0-rc.41) (2026-10-31)


### Bug Fixes

* **gateway:** keep invalid grains invalid, reap paced chunks unblocked ([#409](https://github.com/qvest-digital/mxl-k8s/issues/409)) ([367aedf](https://github.com/qvest-digital/mxl-k8s/commit/367aedf782ecde00e2227010628faebd43dada71))

## [1.1.0-rc.40](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.39...v1.1.0-rc.40) (2026-10-31)


### Features

* **chart:** set the verbs ACK timeout to 14 by default ([#407](https://github.com/qvest-digital/mxl-k8s/issues/407)) ([41d0a1b](https://github.com/qvest-digital/mxl-k8s/commit/41d0a1b868ceeee7e4b8b4e5729b2ea85bf866da))
* **gateway:** count mirror delivery by transfer completion ([#407](https://github.com/qvest-digital/mxl-k8s/issues/407)) ([41d0a1b](https://github.com/qvest-digital/mxl-k8s/commit/41d0a1b868ceeee7e4b8b4e5729b2ea85bf866da))


### Bug Fixes

* **agent:** do not publish a flow whose output lookup failed ([#406](https://github.com/qvest-digital/mxl-k8s/issues/406)) ([7c300f8](https://github.com/qvest-digital/mxl-k8s/commit/7c300f85da83fe900eafce18e18cc2e2039c319c))
* **gateway:** offer each grain to the initiator once ([#407](https://github.com/qvest-digital/mxl-k8s/issues/407)) ([41d0a1b](https://github.com/qvest-digital/mxl-k8s/commit/41d0a1b868ceeee7e4b8b4e5729b2ea85bf866da))

## [1.1.0-rc.39](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.38...v1.1.0-rc.39) (2026-10-29)


### Bug Fixes

* **gateway:** forget a mirror's re-adds when its source leaves the node ([#403](https://github.com/qvest-digital/mxl-k8s/issues/403)) ([8347e34](https://github.com/qvest-digital/mxl-k8s/commit/8347e3460fdbcda3dbe5e0a950858a82725fad8d))
* **operator:** keep a mirror a same-node replacement reader still reads ([#405](https://github.com/qvest-digital/mxl-k8s/issues/405)) ([0bf423d](https://github.com/qvest-digital/mxl-k8s/commit/0bf423dcd9e4e99c9807577eae2f78b546cd2361))

## [1.1.0-rc.38](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.37...v1.1.0-rc.38) (2026-10-28)


### Bug Fixes

* **gateway:** add a target again once its initiator has dropped it ([0bf5fde](https://github.com/qvest-digital/mxl-k8s/commit/0bf5fdeda56066ff8e9d49a53ea4ca808a690d01))


### Dependencies

* **go-mxl:** update go-mxl to v1.1.0-rc.9 ([0bf5fde](https://github.com/qvest-digital/mxl-k8s/commit/0bf5fdeda56066ff8e9d49a53ea4ca808a690d01))

## [1.1.0-rc.37](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.36...v1.1.0-rc.37) (2026-10-28)


### Features

* **gateway:** report how long each stage of a source re-add took ([2156ed2](https://github.com/qvest-digital/mxl-k8s/commit/2156ed2268a362db9efb5272e74de75ee8878d48))


### Bug Fixes

* **gateway:** find a flow directory to reclaim in the domain listing ([#399](https://github.com/qvest-digital/mxl-k8s/issues/399)) ([3798f6d](https://github.com/qvest-digital/mxl-k8s/commit/3798f6d73150d18ffc002f9505c24f768e737d0d))
* **gateway:** recover a target when its source's transfers do not land ([2156ed2](https://github.com/qvest-digital/mxl-k8s/commit/2156ed2268a362db9efb5272e74de75ee8878d48))
* **gateway:** set a target up sooner when its source sends into silence ([2156ed2](https://github.com/qvest-digital/mxl-k8s/commit/2156ed2268a362db9efb5272e74de75ee8878d48))

## [1.1.0-rc.36](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.35...v1.1.0-rc.36) (2026-10-28)


### Bug Fixes

* **gateway:** stop setting an RC target up again on a source re-add ([#396](https://github.com/qvest-digital/mxl-k8s/issues/396)) ([5bb09b3](https://github.com/qvest-digital/mxl-k8s/commit/5bb09b30e513957528e50c50baa5c687d2eed121))

## [1.1.0-rc.35](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.34...v1.1.0-rc.35) (2026-10-28)


### Dependencies

* **go-mxl:** update go-mxl to v1.1.0-rc.8 ([#394](https://github.com/qvest-digital/mxl-k8s/issues/394)) ([2c95d72](https://github.com/qvest-digital/mxl-k8s/commit/2c95d723d9135ccb18d4cdeccf9823c04ce8f08d))

## [1.1.0-rc.34](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.33...v1.1.0-rc.34) (2026-10-28)


### Features

* **exporter:** report flows in every domain on the node ([#388](https://github.com/qvest-digital/mxl-k8s/issues/388)) ([89ca77f](https://github.com/qvest-digital/mxl-k8s/commit/89ca77f74ce169ce5fa9e7d1cd233eeb318aa5a7))


### Bug Fixes

* **agent:** spread burst-refused mirror retries over freed places ([#392](https://github.com/qvest-digital/mxl-k8s/issues/392)) ([a4ddc73](https://github.com/qvest-digital/mxl-k8s/commit/a4ddc7329f07b05ad3401cc8aad5461dfca8a5a6))
* **gateway:** judge a late-opened domain's markers after a pass ([#390](https://github.com/qvest-digital/mxl-k8s/issues/390)) ([779dc89](https://github.com/qvest-digital/mxl-k8s/commit/779dc896c251653097874543bfb6f5b13ba3bcd6))
* **gateway:** judge only domains open before a pass reconciles ([#393](https://github.com/qvest-digital/mxl-k8s/issues/393)) ([f88c798](https://github.com/qvest-digital/mxl-k8s/commit/f88c79813a123eca63b85735d85d88bc46b801d0))
* **gateway:** sweep every domain ready on the node ([#387](https://github.com/qvest-digital/mxl-k8s/issues/387)) ([78a06ba](https://github.com/qvest-digital/mxl-k8s/commit/78a06ba9ea81dbd70b47d8352e104e464db90de0))

## [1.1.0-rc.33](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.32...v1.1.0-rc.33) (2026-10-28)


### Features

* **agent:** limit the mirrors a pod gets created on demand ([#385](https://github.com/qvest-digital/mxl-k8s/issues/385)) ([ed677bb](https://github.com/qvest-digital/mxl-k8s/commit/ed677bb7d18fc755de8fecc315d712a44180507b))
* **api:** add MxlFlowMirror status.targetAddedAt ([9806ee9](https://github.com/qvest-digital/mxl-k8s/commit/9806ee9f420c0e2b98a9b0b38ee0321284b19929))
* **operator:** report a redundancy set's output down with its gateway ([#382](https://github.com/qvest-digital/mxl-k8s/issues/382)) ([1bad348](https://github.com/qvest-digital/mxl-k8s/commit/1bad348680048d58548ae98e933e6617b41c750e))


### Bug Fixes

* **agent:** resolve a reader's pod before any local flow check ([#379](https://github.com/qvest-digital/mxl-k8s/issues/379)) ([3d49346](https://github.com/qvest-digital/mxl-k8s/commit/3d49346b9060c09ab007b7714fceca4bc86d3ba3))
* **gateway:** keep placeholder markers until they are held again ([#380](https://github.com/qvest-digital/mxl-k8s/issues/380)) ([057956f](https://github.com/qvest-digital/mxl-k8s/commit/057956f88f78718dce11976ad96278a2cb22cb17))
* **gateway:** log the times a source re-add was judged on ([#386](https://github.com/qvest-digital/mxl-k8s/issues/386)) ([1156128](https://github.com/qvest-digital/mxl-k8s/commit/11561280ea901ebabefc75a89c62d3921d579d4e))
* **gateway:** set an RC target up again when its source reconnects ([9806ee9](https://github.com/qvest-digital/mxl-k8s/commit/9806ee9f420c0e2b98a9b0b38ee0321284b19929))

## [1.1.0-rc.32](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.31...v1.1.0-rc.32) (2026-10-27)


### Bug Fixes

* **gateway:** exit within the termination grace period ([#376](https://github.com/qvest-digital/mxl-k8s/issues/376)) ([a056a0b](https://github.com/qvest-digital/mxl-k8s/commit/a056a0ba5d52bc21cc19d0dc74d35401a6276a0b))

## [1.1.0-rc.31](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.30...v1.1.0-rc.31) (2026-10-27)


### Bug Fixes

* **gateway:** hold a stalled member until it advances steadily ([#374](https://github.com/qvest-digital/mxl-k8s/issues/374)) ([6a10c13](https://github.com/qvest-digital/mxl-k8s/commit/6a10c1326461df5ac884f5c1000b169077dab905))

## [1.1.0-rc.30](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.29...v1.1.0-rc.30) (2026-10-26)


### Features

* report a redundancy set member that stops advancing ([#371](https://github.com/qvest-digital/mxl-k8s/issues/371)) ([0715ca0](https://github.com/qvest-digital/mxl-k8s/commit/0715ca0aef8b63b045a7aab73d2cd0f97b0ed31a))

## [1.1.0-rc.29](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.28...v1.1.0-rc.29) (2026-10-26)


### Features

* **gateway:** log whether a merge engine can replace members in place ([#369](https://github.com/qvest-digital/mxl-k8s/issues/369)) ([ddf2036](https://github.com/qvest-digital/mxl-k8s/commit/ddf2036add2b664e0a2be078603884e05d867945))

## [1.1.0-rc.28](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.27...v1.1.0-rc.28) (2026-10-26)


### Bug Fixes

* **agent:** publish Origin for a producer in a mirror's copy ([#367](https://github.com/qvest-digital/mxl-k8s/issues/367)) ([ee6fe35](https://github.com/qvest-digital/mxl-k8s/commit/ee6fe359524d31f51a4ae4df9996266f7b218b54))
* **gateway:** count only shared flocks as writers ([#367](https://github.com/qvest-digital/mxl-k8s/issues/367)) ([ee6fe35](https://github.com/qvest-digital/mxl-k8s/commit/ee6fe359524d31f51a4ae4df9996266f7b218b54))
* **gateway:** stand a target down for a local writer, never reclaim ([#367](https://github.com/qvest-digital/mxl-k8s/issues/367)) ([ee6fe35](https://github.com/qvest-digital/mxl-k8s/commit/ee6fe359524d31f51a4ae4df9996266f7b218b54))

## [1.1.0-rc.27](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.26...v1.1.0-rc.27) (2026-10-26)


### Bug Fixes

* **gateway:** put a restarted member's ring into the output's views ([#364](https://github.com/qvest-digital/mxl-k8s/issues/364)) ([7eea632](https://github.com/qvest-digital/mxl-k8s/commit/7eea6321813cbb1d19a5d44e398b4b19d0e762e1))

## [1.1.0-rc.26](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.25...v1.1.0-rc.26) (2026-10-25)


### Features

* serve MXL domains from mxlfs behind mxlfs.enabled, with redundancy sets ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))


### Bug Fixes

* **agent:** create an MxlFlow only from the Origin's copy ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))
* **agent:** refresh a flow's definition before claiming its Origin ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))
* **chart:** render no argument for an empty string flag ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))
* **gateway:** mirror an empty data grain as an empty grain ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))
* **gateway:** mirror ANC data grains by their committed length ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))

## [1.1.0-rc.25](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.24...v1.1.0-rc.25) (2026-10-22)


### Bug Fixes

* **exporter:** judge event flows by their last write ([84a7c2e](https://github.com/qvest-digital/mxl-k8s/commit/84a7c2eb65553340da18d1a2d3866e1d2cead8a3))


### Dependencies

* **go-mxl:** update go-mxl to v1.1.0-rc.7 ([84a7c2e](https://github.com/qvest-digital/mxl-k8s/commit/84a7c2eb65553340da18d1a2d3866e1d2cead8a3))

## [1.1.0-rc.24](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.23...v1.1.0-rc.24) (2026-10-16)


### Bug Fixes

* **agent:** refresh a flow definition the producer changed ([#354](https://github.com/qvest-digital/mxl-k8s/issues/354)) ([231836b](https://github.com/qvest-digital/mxl-k8s/commit/231836b42db948e863ec5df68fb6bc92d7619838))

## [1.1.0-rc.23](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.22...v1.1.0-rc.23) (2026-09-29)


### Bug Fixes

* **gateway:** serialise and dedupe commits to a flow two mirrors share ([#351](https://github.com/qvest-digital/mxl-k8s/issues/351)) ([ffa6287](https://github.com/qvest-digital/mxl-k8s/commit/ffa62873835b71e933411e9f526b6cbb8da14944)), closes [#349](https://github.com/qvest-digital/mxl-k8s/issues/349)

## [1.1.0-rc.22](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.21...v1.1.0-rc.22) (2026-09-29)


### Bug Fixes

* **chart:** grant the RDMA gateway IPC_LOCK only ([#348](https://github.com/qvest-digital/mxl-k8s/issues/348)) ([e5fdb4c](https://github.com/qvest-digital/mxl-k8s/commit/e5fdb4c42938950887679c28f0479da616f3ca03))
* **gateway:** disable EFA shm and async preemption in the image ([#348](https://github.com/qvest-digital/mxl-k8s/issues/348)) ([e5fdb4c](https://github.com/qvest-digital/mxl-k8s/commit/e5fdb4c42938950887679c28f0479da616f3ca03))
* **gateway:** keep a dropped mirror Failed against a concurrent recovery ([#347](https://github.com/qvest-digital/mxl-k8s/issues/347)) ([bc9ee57](https://github.com/qvest-digital/mxl-k8s/commit/bc9ee5749e3b436582d65d7fdde35a43c9080ddd))
* **gateway:** never pace grains on an EFA mirror ([#348](https://github.com/qvest-digital/mxl-k8s/issues/348)) ([e5fdb4c](https://github.com/qvest-digital/mxl-k8s/commit/e5fdb4c42938950887679c28f0479da616f3ca03))


### Dependencies

* **go-mxl:** update to v1.1.0-rc.6 ([#348](https://github.com/qvest-digital/mxl-k8s/issues/348)) ([e5fdb4c](https://github.com/qvest-digital/mxl-k8s/commit/e5fdb4c42938950887679c28f0479da616f3ca03))

## [1.1.0-rc.21](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.20...v1.1.0-rc.21) (2026-09-24)


### Features

* **agent:** mirror another domain only between multi-domain gateways ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **agent:** track and mirror the flows of every MxlDomain on the node ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **api:** name flows, mirrors and leases by domain and id ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **api:** place a domain without a directory at domains/&lt;id&gt; ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **chart:** mount domains/ in the gateway and make domain directories optional ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **gateway:** mirror a flow in the MxlDomain its mirror names ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **operator:** key receivers, mirrors and leases by domain and id ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))


### Bug Fixes

* **agent:** claim origin and resolve the primary domain for every path ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **agent:** refuse a primary domain path inside domains/ ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **agent:** stop a fanotify watcher that has nothing to read ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **api:** check the Origin Lease of the flow in its own domain ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **api:** spell the primary domain one way only and keep MxlDomain names DNS labels ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))
* **gateway:** label mirror and location metrics with the domain ([f51382a](https://github.com/qvest-digital/mxl-k8s/commit/f51382ab8ff8a66f729fe45426aab8f1713109d6))

## [1.1.0-rc.20](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.19...v1.1.0-rc.20) (2026-09-23)


### ⚠ BREAKING CHANGES

* **api:** MxlDomain spec.nodeName and spec.hostPath, and the top-level status capacity, free-bytes, fanotify and lastSeen fields, are gone. spec.id and spec.directory are required. Objects in the old per-node shape are deleted by the operator.

### Features

* **agent:** materialise every MxlDomain selected for the node ([b1ac9ec](https://github.com/qvest-digital/mxl-k8s/commit/b1ac9eca2bb1ce90dedb8c5297d7778ab9161686))
* **api:** make MxlDomain the domain and write its identity to nodes ([b1ac9ec](https://github.com/qvest-digital/mxl-k8s/commit/b1ac9eca2bb1ce90dedb8c5297d7778ab9161686))
* **chart:** create MxlDomains from values and keep their ids ([b1ac9ec](https://github.com/qvest-digital/mxl-k8s/commit/b1ac9eca2bb1ce90dedb8c5297d7778ab9161686))
* **operator:** summarise MxlDomain nodes and drop the per-node shape ([b1ac9ec](https://github.com/qvest-digital/mxl-k8s/commit/b1ac9eca2bb1ce90dedb8c5297d7778ab9161686))


### Bug Fixes

* **agent:** say why an intent outside the mirrored domain is refused ([b1ac9ec](https://github.com/qvest-digital/mxl-k8s/commit/b1ac9eca2bb1ce90dedb8c5297d7778ab9161686))

## [1.1.0-rc.19](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.18...v1.1.0-rc.19) (2026-09-09)


### Bug Fixes

* **chart:** raise the gateway resync period to 60s ([#339](https://github.com/qvest-digital/mxl-k8s/issues/339)) ([e78fb2a](https://github.com/qvest-digital/mxl-k8s/commit/e78fb2ab7ffa79a3c5d3db343abd116afcd913aa))

## [1.1.0-rc.18](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.17...v1.1.0-rc.18) (2026-09-06)


### Bug Fixes

* **agent:** stop publishing a location for a flow nothing writes to ([#335](https://github.com/qvest-digital/mxl-k8s/issues/335)) ([41e1b95](https://github.com/qvest-digital/mxl-k8s/commit/41e1b95657d523a6a93327206b4775c00a5af900))
* **api:** parse a Lease name whose node name contains dashes ([#335](https://github.com/qvest-digital/mxl-k8s/issues/335)) ([41e1b95](https://github.com/qvest-digital/mxl-k8s/commit/41e1b95657d523a6a93327206b4775c00a5af900))
* **operator:** collect the flows, mirrors and leases nothing justifies ([#335](https://github.com/qvest-digital/mxl-k8s/issues/335)) ([41e1b95](https://github.com/qvest-digital/mxl-k8s/commit/41e1b95657d523a6a93327206b4775c00a5af900))

## [1.1.0-rc.17](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.16...v1.1.0-rc.17) (2026-09-06)


### Bug Fixes

* **gateway:** wake the sample loop twice per committed batch ([#332](https://github.com/qvest-digital/mxl-k8s/issues/332)) ([b3e4689](https://github.com/qvest-digital/mxl-k8s/commit/b3e4689197d163d8a03761952fbad5020a499184))


### Dependencies

* **go-mxl:** update to v1.1.0-rc.4 ([#333](https://github.com/qvest-digital/mxl-k8s/issues/333)) ([bf99f28](https://github.com/qvest-digital/mxl-k8s/commit/bf99f283dc0ca10f4d3cdbe0de5b09cfb824a58a))

## [1.1.0-rc.16](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.15...v1.1.0-rc.16) (2026-09-05)


### Features

* **gateway:** report how evenly a flow is delivered ([#327](https://github.com/qvest-digital/mxl-k8s/issues/327)) ([0e1206e](https://github.com/qvest-digital/mxl-k8s/commit/0e1206e78d823b88df993ca6dc1ed95f23303179))


### Bug Fixes

* **gateway:** pace sample transfers and stop skipping live samples ([#328](https://github.com/qvest-digital/mxl-k8s/issues/328)) ([1f6001a](https://github.com/qvest-digital/mxl-k8s/commit/1f6001af7af3db3b026477fd7f77e6a9bc94e1aa))


### Build System

* **deps:** bump go-mxl to v1.1.0-rc.3 ([#331](https://github.com/qvest-digital/mxl-k8s/issues/331)) ([db8a874](https://github.com/qvest-digital/mxl-k8s/commit/db8a87413b88f4a57aa16032b9253c1b7cce1188))

## [1.1.0-rc.15](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.14...v1.1.0-rc.15) (2026-09-05)


### Bug Fixes

* **gateway:** hold only IP-addressed providers to the bind address ([#326](https://github.com/qvest-digital/mxl-k8s/issues/326)) ([5004097](https://github.com/qvest-digital/mxl-k8s/commit/50040970049ba4804c3f41f67b902cff5f527ab3))

## [1.1.0-rc.14](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.13...v1.1.0-rc.14) (2026-09-05)


### Bug Fixes

* **gateway:** count true production and drop duplicate sample arrivals ([#323](https://github.com/qvest-digital/mxl-k8s/issues/323)) ([9e56725](https://github.com/qvest-digital/mxl-k8s/commit/9e567259e56c42880ecfdd7b2a9fbbb79ddd318d))

## [1.1.0-rc.13](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.12...v1.1.0-rc.13) (2026-09-05)


### Bug Fixes

* **gateway:** starve out trickle-delivering sample loops ([#321](https://github.com/qvest-digital/mxl-k8s/issues/321)) ([a104112](https://github.com/qvest-digital/mxl-k8s/commit/a1041120f68caf03d7b299d32d6ad4476c98e56a))

## [1.1.0-rc.12](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.11...v1.1.0-rc.12) (2026-09-04)


### Bug Fixes

* **gateway:** recover sample-mirror wedges instead of pinning them ([#319](https://github.com/qvest-digital/mxl-k8s/issues/319)) ([78f335d](https://github.com/qvest-digital/mxl-k8s/commit/78f335d067de1ab5777fa0a893993bb40369a5b4))

## [1.1.0-rc.11](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.10...v1.1.0-rc.11) (2026-09-04)


### Features

* **chart:** make the domain's SELinux context configurable ([#317](https://github.com/qvest-digital/mxl-k8s/issues/317)) ([fadf5da](https://github.com/qvest-digital/mxl-k8s/commit/fadf5da145404fce7d2092bd187209c04446ecd9))

## [1.1.0-rc.10](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.9...v1.1.0-rc.10) (2026-09-04)


### Features

* **gateway:** restart on RDMA devices the providers never enumerated ([#313](https://github.com/qvest-digital/mxl-k8s/issues/313)) ([a04a968](https://github.com/qvest-digital/mxl-k8s/commit/a04a9681803aa0d46a1ce7485d37b85a5564da31))


### Bug Fixes

* **gateway:** bound sample catch-up to stop aged-out burst ([#315](https://github.com/qvest-digital/mxl-k8s/issues/315)) ([ba95868](https://github.com/qvest-digital/mxl-k8s/commit/ba95868249f7ae5aa198fca5241e95c87fc3c1d2))


### Code Refactoring

* **gateway:** share one initiator per flow on the source side ([#314](https://github.com/qvest-digital/mxl-k8s/issues/314)) ([981f522](https://github.com/qvest-digital/mxl-k8s/commit/981f522ade61984d7ebfb52cdf44e5e55a0af7a6))

## [1.1.0-rc.9](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.8...v1.1.0-rc.9) (2026-09-03)


### Bug Fixes

* **gateway:** blocking MakeProgress for verbs, grain-rate audio tick ([#311](https://github.com/qvest-digital/mxl-k8s/issues/311)) ([d089c24](https://github.com/qvest-digital/mxl-k8s/commit/d089c2455a18d4ca05c16eb62c5f19c26f08ae86))
* **gateway:** use blocking MakeProgress for verbs and grain-rate interval for audio ([d089c24](https://github.com/qvest-digital/mxl-k8s/commit/d089c2455a18d4ca05c16eb62c5f19c26f08ae86))

## [1.1.0-rc.8](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.7...v1.1.0-rc.8) (2026-09-03)


### Features

* **gateway:** report RDMA devices missing from the provider probe ([#307](https://github.com/qvest-digital/mxl-k8s/issues/307)) ([1a7f82d](https://github.com/qvest-digital/mxl-k8s/commit/1a7f82dddf54336abe140e5975f5817fe27a21bb))


### Bug Fixes

* **gateway:** degrade a wedged target-side mirror instead of deadlocking ([#309](https://github.com/qvest-digital/mxl-k8s/issues/309)) ([d54b5d8](https://github.com/qvest-digital/mxl-k8s/commit/d54b5d89de810c2e36e9d9de7100c6838c80a042))


### Dependencies

* **gomod:** update go modules to v0.37.0 ([#306](https://github.com/qvest-digital/mxl-k8s/issues/306)) ([bc5ae4a](https://github.com/qvest-digital/mxl-k8s/commit/bc5ae4a104632bd54477e04d8d13d70759a1ec7b))


### Build System

* **deps:** bump go-mxl to v1.1.0-rc.2 ([#310](https://github.com/qvest-digital/mxl-k8s/issues/310)) ([53eec9a](https://github.com/qvest-digital/mxl-k8s/commit/53eec9a1c1c75e23b9b0007fbd62d0ccc7ad1cea))

## [1.1.0-rc.7](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.6...v1.1.0-rc.7) (2026-08-27)


### Bug Fixes

* **agent:** keep an Origin a producer claimed ([#304](https://github.com/qvest-digital/mxl-k8s/issues/304)) ([b6ee23f](https://github.com/qvest-digital/mxl-k8s/commit/b6ee23f9a013f75a904a15d57878a7f2f10a5da9)), closes [#303](https://github.com/qvest-digital/mxl-k8s/issues/303)


### Dependencies

* **gomod:** update go modules ([#295](https://github.com/qvest-digital/mxl-k8s/issues/295)) ([c4e0d3c](https://github.com/qvest-digital/mxl-k8s/commit/c4e0d3c1826ee5ed3f680aa8ef1ca4930bb8281e))
* **tools:** update ci tool versions ([#301](https://github.com/qvest-digital/mxl-k8s/issues/301)) ([471cc56](https://github.com/qvest-digital/mxl-k8s/commit/471cc567a77b371d2c98be53f3dcd2584b948c6f))

## [1.1.0-rc.6](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.5...v1.1.0-rc.6) (2026-08-24)


### Features

* **gateway:** reclaim flow scaffolds no writer is building ([#298](https://github.com/qvest-digital/mxl-k8s/issues/298)) ([408d550](https://github.com/qvest-digital/mxl-k8s/commit/408d550ed8b531e9688af4a8de536fdf9a9a2213))


### Bug Fixes

* **gateway:** read a flow libmxl cannot find as having no writer ([#296](https://github.com/qvest-digital/mxl-k8s/issues/296)) ([58fa7e8](https://github.com/qvest-digital/mxl-k8s/commit/58fa7e800442a0050b3e0a91d9361cb4441211f4))

## [1.1.0-rc.5](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.4...v1.1.0-rc.5) (2026-08-18)


### Bug Fixes

* **gateway:** check writer liveness on every failing source state ([#291](https://github.com/qvest-digital/mxl-k8s/issues/291)) ([b23ccb2](https://github.com/qvest-digital/mxl-k8s/commit/b23ccb2a601729c9076942b30af8479fbf038e50))
* **gateway:** record the probed head on the sample path ([#291](https://github.com/qvest-digital/mxl-k8s/issues/291)) ([b23ccb2](https://github.com/qvest-digital/mxl-k8s/commit/b23ccb2a601729c9076942b30af8479fbf038e50))


### Continuous Integration

* bump the go-mxl builder and keep both its images tracked ([#292](https://github.com/qvest-digital/mxl-k8s/issues/292)) ([b5d3f63](https://github.com/qvest-digital/mxl-k8s/commit/b5d3f63ced72e1a37cd7a29d8a9e12b936146853))

## [1.1.0-rc.4](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.3...v1.1.0-rc.4) (2026-08-17)


### Features

* **api:** record when a flow's origin moves and what confirmed it ([#285](https://github.com/qvest-digital/mxl-k8s/issues/285)) ([0de36fc](https://github.com/qvest-digital/mxl-k8s/commit/0de36fc670ef4600d469dbb1ad98670c8cd382d3))
* emit events across the whole mirror flow lifecycle ([#285](https://github.com/qvest-digital/mxl-k8s/issues/285)) ([0de36fc](https://github.com/qvest-digital/mxl-k8s/commit/0de36fc670ef4600d469dbb1ad98670c8cd382d3))


### Bug Fixes

* **chart:** put flow_id where the metadata table is read from ([#284](https://github.com/qvest-digital/mxl-k8s/issues/284)) ([eaab973](https://github.com/qvest-digital/mxl-k8s/commit/eaab973bf3fc32dd9082196ef9a6dfacdecadb4c))
* **chart:** separate flow ended from writer stopped ([#284](https://github.com/qvest-digital/mxl-k8s/issues/284)) ([eaab973](https://github.com/qvest-digital/mxl-k8s/commit/eaab973bf3fc32dd9082196ef9a6dfacdecadb4c))
* **exporter:** bound a departed flow to one domain GC sweep ([#284](https://github.com/qvest-digital/mxl-k8s/issues/284)) ([eaab973](https://github.com/qvest-digital/mxl-k8s/commit/eaab973bf3fc32dd9082196ef9a6dfacdecadb4c))
* **exporter:** log through the same logger as the other services ([#286](https://github.com/qvest-digital/mxl-k8s/issues/286)) ([fa4e07f](https://github.com/qvest-digital/mxl-k8s/commit/fa4e07fdc255435109d3d4831540874823b2c18e))
* **gateway:** leave grain pacing off unless configured ([#289](https://github.com/qvest-digital/mxl-k8s/issues/289)) ([a7bebee](https://github.com/qvest-digital/mxl-k8s/commit/a7bebee14f83ab0c0c4cbdf33211ffed12127cc6))
* **gateway:** release a source reader whose flow has no writer ([#285](https://github.com/qvest-digital/mxl-k8s/issues/285)) ([0de36fc](https://github.com/qvest-digital/mxl-k8s/commit/0de36fc670ef4600d469dbb1ad98670c8cd382d3))
* **gateway:** retry a full send queue instead of falling behind it ([#278](https://github.com/qvest-digital/mxl-k8s/issues/278)) ([524e6bd](https://github.com/qvest-digital/mxl-k8s/commit/524e6bd9bc8abf479679d5b3c62c911057f30405))
* report a flow that left the domain as gone, not stalled ([#284](https://github.com/qvest-digital/mxl-k8s/issues/284)) ([eaab973](https://github.com/qvest-digital/mxl-k8s/commit/eaab973bf3fc32dd9082196ef9a6dfacdecadb4c))


### Dependencies

* **gomod:** update module github.com/go-logr/logr to v1.4.4 ([#287](https://github.com/qvest-digital/mxl-k8s/issues/287)) ([b90ea76](https://github.com/qvest-digital/mxl-k8s/commit/b90ea7654eb21b39614b1b0a7de23da6731e8d97))
* **gomod:** update module github.com/stretchr/testify to v1.12.0 ([#282](https://github.com/qvest-digital/mxl-k8s/issues/282)) ([251c3ff](https://github.com/qvest-digital/mxl-k8s/commit/251c3ff8703a75546273142b7a2e3eb071cf003d))


### Continuous Integration

* **images:** gate the kind suite on what a diff can change ([#288](https://github.com/qvest-digital/mxl-k8s/issues/288)) ([b317d05](https://github.com/qvest-digital/mxl-k8s/commit/b317d05f158de9a1fd54eb2f40613a5403c3e82c))

## [1.1.0-rc.3](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.2...v1.1.0-rc.3) (2026-08-15)


### Features

* **gateway:** pace grain transmission and stop polling the fabric ([#275](https://github.com/qvest-digital/mxl-k8s/issues/275)) ([86655c3](https://github.com/qvest-digital/mxl-k8s/commit/86655c315f524285d7a152ae226a191ff6c07ddd))


### Dependencies

* **tools:** update module github.com/vektra/mockery/v3 to v3.7.3 ([#274](https://github.com/qvest-digital/mxl-k8s/issues/274)) ([9b8166f](https://github.com/qvest-digital/mxl-k8s/commit/9b8166ff6d07283559571368586deda67318d9ce))

## [1.1.0-rc.2](https://github.com/qvest-digital/mxl-k8s/compare/v1.1.0-rc.1...v1.1.0-rc.2) (2026-08-14)


### Features

* **agent:** deliver the LD_PRELOAD shim from the node ([#271](https://github.com/qvest-digital/mxl-k8s/issues/271)) ([838d937](https://github.com/qvest-digital/mxl-k8s/commit/838d9370c47bee81ffaf501bb98d7e72ce3e52ec))


### Dependencies

* **gomod:** update module github.com/prometheus/client_golang to v1.24.1 ([#270](https://github.com/qvest-digital/mxl-k8s/issues/270)) ([a08614b](https://github.com/qvest-digital/mxl-k8s/commit/a08614b45dce679505241c44dbfcb134d159ee76))

## [1.1.0-rc.1](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.24...v1.1.0-rc.1) (2026-08-13)


### Features

* build against libmxl 1.1.0-rc1 via go-mxl 1.1.0-rc.1 ([#269](https://github.com/qvest-digital/mxl-k8s/issues/269)) ([f1579fa](https://github.com/qvest-digital/mxl-k8s/commit/f1579fa2de8dbcad7ad3cfdcbc298ca81ae33e93))


### Bug Fixes

* **gateway:** classify target progress errors instead of assuming fatal ([#267](https://github.com/qvest-digital/mxl-k8s/issues/267)) ([7143cda](https://github.com/qvest-digital/mxl-k8s/commit/7143cdaaa5f7dade289f34161da13c69b1519999))

## [1.0.0-rc.24](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.23...v1.0.0-rc.24) (2026-08-11)


### Bug Fixes

* **gateway:** keep the mirror throughput label set unique ([#263](https://github.com/qvest-digital/mxl-k8s/issues/263)) ([a9678eb](https://github.com/qvest-digital/mxl-k8s/commit/a9678eb71765b6be90f7aafcc99f8081f8d84c19))

## [1.0.0-rc.23](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.22...v1.0.0-rc.23) (2026-08-11)


### Features

* **gateway:** measure mirror throughput and show it per node ([#260](https://github.com/qvest-digital/mxl-k8s/issues/260)) ([a9087cc](https://github.com/qvest-digital/mxl-k8s/commit/a9087ccf986161bc0f76ec4e7c2d48131e8993eb))


### Bug Fixes

* judge flow activity and mirror wedges on evidence that moves ([#258](https://github.com/qvest-digital/mxl-k8s/issues/258)) ([27996eb](https://github.com/qvest-digital/mxl-k8s/commit/27996eb6b84d82ee170b8337d64d1df2ad4cf200))

## [1.0.0-rc.22](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.21...v1.0.0-rc.22) (2026-08-11)


### Features

* **chart:** expose the gateway tuning flags as values ([#257](https://github.com/qvest-digital/mxl-k8s/issues/257)) ([314dec5](https://github.com/qvest-digital/mxl-k8s/commit/314dec5ea5b3a9e7e625030c13edef96bdbb6ff2))
* **exporter:** build against go-mxl v1.0.0-rc.15 ([b96318d](https://github.com/qvest-digital/mxl-k8s/commit/b96318d5d51e48496b7824d782b3b98ea646de98))


### Bug Fixes

* **exporter:** make flow activity a property of the flow ([#252](https://github.com/qvest-digital/mxl-k8s/issues/252)) ([5f10b1b](https://github.com/qvest-digital/mxl-k8s/commit/5f10b1bbe28c0a56065cc3e8c13dc9341d6d321d))
* **gateway:** make the target open backoff authoritative ([#255](https://github.com/qvest-digital/mxl-k8s/issues/255)) ([aa22733](https://github.com/qvest-digital/mxl-k8s/commit/aa22733ffc9bd0ce0c96eee4be5a7001707324fb))


### Dependencies

* **gomod:** update go modules ([#254](https://github.com/qvest-digital/mxl-k8s/issues/254)) ([40bcd47](https://github.com/qvest-digital/mxl-k8s/commit/40bcd47a69640c4b317e301e5532785f1e388b3b))
* **gomod:** update module github.com/go-logr/logr to v1.4.4 ([#256](https://github.com/qvest-digital/mxl-k8s/issues/256)) ([83427ad](https://github.com/qvest-digital/mxl-k8s/commit/83427ad1bc17cc5873dde072d1952fe3b0c1df7a))


### Performance

* **gateway:** stop rewriting the target descriptor on every tick ([#250](https://github.com/qvest-digital/mxl-k8s/issues/250)) ([b96318d](https://github.com/qvest-digital/mxl-k8s/commit/b96318d5d51e48496b7824d782b3b98ea646de98))


### Continuous Integration

* **renovate:** drop the "*" that invalidates the gomod group rule ([#251](https://github.com/qvest-digital/mxl-k8s/issues/251)) ([ac82911](https://github.com/qvest-digital/mxl-k8s/commit/ac8291151e8dceeb9b493e20da81d10dba0deaa8)), closes [#215](https://github.com/qvest-digital/mxl-k8s/issues/215)

## [1.0.0-rc.21](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.20...v1.0.0-rc.21) (2026-08-10)


### Features

* **chart:** ship a flow metrics dashboard behind a toggle ([63e3676](https://github.com/qvest-digital/mxl-k8s/commit/63e367668af0e1808f4e8232757979c3758bd3e2))
* **exporter:** export MXL flow metrics once per node ([#245](https://github.com/qvest-digital/mxl-k8s/issues/245)) ([63e3676](https://github.com/qvest-digital/mxl-k8s/commit/63e367668af0e1808f4e8232757979c3758bd3e2))
* **kind:** bring the demo up with a monitoring stack ([63e3676](https://github.com/qvest-digital/mxl-k8s/commit/63e367668af0e1808f4e8232757979c3758bd3e2))


### Bug Fixes

* **operator:** keep the orphaned-mirror delete from being abandoned ([#243](https://github.com/qvest-digital/mxl-k8s/issues/243)) ([ad0a960](https://github.com/qvest-digital/mxl-k8s/commit/ad0a960201676d13e8d83d267be4ae2612d01b3a))


### Build System

* **shim:** fail the build above the supported glibc floor ([#241](https://github.com/qvest-digital/mxl-k8s/issues/241)) ([9a85e6f](https://github.com/qvest-digital/mxl-k8s/commit/9a85e6f390fc30640b57864ea971460fdecbe684))

## [1.0.0-rc.20](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.19...v1.0.0-rc.20) (2026-08-09)


### Features

* **api:** add targetAttemptCount to MxlFlowMirror status ([61ca815](https://github.com/qvest-digital/mxl-k8s/commit/61ca81526f1f79802753a14ab4a3d7477f00c530))


### Bug Fixes

* **gateway:** escalate and recover a target that cannot open ([#238](https://github.com/qvest-digital/mxl-k8s/issues/238)) ([61ca815](https://github.com/qvest-digital/mxl-k8s/commit/61ca81526f1f79802753a14ab4a3d7477f00c530)), closes [#236](https://github.com/qvest-digital/mxl-k8s/issues/236) [#237](https://github.com/qvest-digital/mxl-k8s/issues/237)
* **shim:** hook __xstat so pre-2.33 glibc consumers raise intent ([#239](https://github.com/qvest-digital/mxl-k8s/issues/239)) ([8c3661a](https://github.com/qvest-digital/mxl-k8s/commit/8c3661a79c4dfc6b460c909c2c2968abe1af2661))

## [1.0.0-rc.19](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.18...v1.0.0-rc.19) (2026-08-09)


### Features

* **operator:** delete MxlNodeCapabilities of departed nodes ([#235](https://github.com/qvest-digital/mxl-k8s/issues/235)) ([b0090e1](https://github.com/qvest-digital/mxl-k8s/commit/b0090e1779d9b724c45e242d0c1179b334879661))


### Bug Fixes

* **gateway:** own MxlNodeCapabilities by node, rate-limit the probe ([#233](https://github.com/qvest-digital/mxl-k8s/issues/233)) ([7d6d098](https://github.com/qvest-digital/mxl-k8s/commit/7d6d09839a3e50e869cdf57752ca3f37b2024f97))


### Miscellaneous

* stop committing the graphify knowledge graph ([#230](https://github.com/qvest-digital/mxl-k8s/issues/230)) ([ec5f564](https://github.com/qvest-digital/mxl-k8s/commit/ec5f5648510b414e4d36282c9b908ea1be90ec10))

## [1.0.0-rc.18](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.17...v1.0.0-rc.18) (2026-08-06)


### Features

* **api:** gate provider selection on probed device counts ([8cc2965](https://github.com/qvest-digital/mxl-k8s/commit/8cc29658f1c9fe5f76c16582a8b0ae2754a1f214))
* **chart:** render one gateway DaemonSet per node class ([#228](https://github.com/qvest-digital/mxl-k8s/issues/228)) ([8cf5424](https://github.com/qvest-digital/mxl-k8s/commit/8cf54245db9e012b67b5bc0dc04169f813ea9df0))
* **gateway:** publish probed providers and scope the fabric ([#227](https://github.com/qvest-digital/mxl-k8s/issues/227)) ([8cc2965](https://github.com/qvest-digital/mxl-k8s/commit/8cc29658f1c9fe5f76c16582a8b0ae2754a1f214))


### Dependencies

* **gateway:** move onto go-mxl 1.0.0-rc.14 ([8cc2965](https://github.com/qvest-digital/mxl-k8s/commit/8cc29658f1c9fe5f76c16582a8b0ae2754a1f214))

## [1.0.0-rc.17](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.16...v1.0.0-rc.17) (2026-08-04)


### Bug Fixes

* **gateway:** select the fabric interface before setup ([#224](https://github.com/qvest-digital/mxl-k8s/issues/224)) ([f7d76e7](https://github.com/qvest-digital/mxl-k8s/commit/f7d76e74cbe7afa3ffc1df855962704766e42e21))

## [1.0.0-rc.16](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.15...v1.0.0-rc.16) (2026-08-04)


### Features

* **operator:** collect flows no node holds and no mirror needs ([6edad0b](https://github.com/qvest-digital/mxl-k8s/commit/6edad0be3a8a54d4793ce00fd425314e3be2fd34))


### Bug Fixes

* **gateway:** keep a flow a local producer has taken over ([#222](https://github.com/qvest-digital/mxl-k8s/issues/222)) ([1a6472f](https://github.com/qvest-digital/mxl-k8s/commit/1a6472ff12742c8049a04741503b13cc795dbe61)), closes [#219](https://github.com/qvest-digital/mxl-k8s/issues/219)
* **gateway:** reopen a source reader whose head stops advancing ([6edad0b](https://github.com/qvest-digital/mxl-k8s/commit/6edad0be3a8a54d4793ce00fd425314e3be2fd34))
* **shim:** report a producer attach only on the flow data file ([#220](https://github.com/qvest-digital/mxl-k8s/issues/220)) ([6edad0b](https://github.com/qvest-digital/mxl-k8s/commit/6edad0be3a8a54d4793ce00fd425314e3be2fd34))


### Dependencies

* **gateway:** move onto go-mxl 1.0.0-rc.12 ([#223](https://github.com/qvest-digital/mxl-k8s/issues/223)) ([a38481c](https://github.com/qvest-digital/mxl-k8s/commit/a38481cdae96c27ceb88ff547431d81aab9aae6f))

## [1.0.0-rc.15](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.14...v1.0.0-rc.15) (2026-08-01)


### Features

* **api:** add ReaderNotAdvancing condition reason ([37e5499](https://github.com/qvest-digital/mxl-k8s/commit/37e5499a130c77e52cee9f8b2958a0b422128d5f))


### Bug Fixes

* **gateway:** surface a source reader whose head stops advancing ([#217](https://github.com/qvest-digital/mxl-k8s/issues/217)) ([37e5499](https://github.com/qvest-digital/mxl-k8s/commit/37e5499a130c77e52cee9f8b2958a0b422128d5f))

## [1.0.0-rc.14](https://github.com/qvest-digital/mxl-k8s/compare/v1.0.0-rc.13...v1.0.0-rc.14) (2026-07-31)


### Continuous Integration

* collapse the release train onto two release-please packages ([#213](https://github.com/qvest-digital/mxl-k8s/issues/213)) ([521e8c8](https://github.com/qvest-digital/mxl-k8s/commit/521e8c8064a354492ceadb5bed70d65d6e48fe90))
