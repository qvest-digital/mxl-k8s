# Changelog

## [1.1.0-rc.67](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.66...api/v1.1.0-rc.67) (2026-12-26)


### Bug Fixes

* **api:** reject a skewBudget that is not a duration ([#540](https://github.com/qvest-digital/mxl-k8s/issues/540)) ([a38838c](https://github.com/qvest-digital/mxl-k8s/commit/a38838c2b49fd270133527f751e3397189ecdb2c))

## [1.1.0-rc.66](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.65...api/v1.1.0-rc.66) (2026-12-26)


### Bug Fixes

* **gateway:** give a held flow to its producer's uid alone ([#536](https://github.com/qvest-digital/mxl-k8s/issues/536)) ([1025f7f](https://github.com/qvest-digital/mxl-k8s/commit/1025f7f249cbc1d01ee35f652c83c287a8b4d1de))

## [1.1.0-rc.65](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.64...api/v1.1.0-rc.65) (2026-12-25)


### Features

* **mxlnode:** allow satellite cluster/host configuration ([#515](https://github.com/qvest-digital/mxl-k8s/issues/515)) ([9ccad4a](https://github.com/qvest-digital/mxl-k8s/commit/9ccad4ae1552292116380b5e29cb180d1608e2cf))

## [1.1.0-rc.64](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.63...api/v1.1.0-rc.64) (2026-12-17)


### Features

* **mxlnode:** replace Node with MXLNode to prepare for multi-cluster MX ([#510](https://github.com/qvest-digital/mxl-k8s/issues/510)) ([b1c722e](https://github.com/qvest-digital/mxl-k8s/commit/b1c722e63239df47baa9cc3afdd00440bc19e6ac))


### Dependencies

* **gomod:** update go modules ([#448](https://github.com/qvest-digital/mxl-k8s/issues/448)) ([decff99](https://github.com/qvest-digital/mxl-k8s/commit/decff9924ba26a20ca7df9309a38639f5e5087c1))

## [1.1.0-rc.63](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.62...api/v1.1.0-rc.63) (2026-12-16)


### Dependencies

* **go-mxl:** update go-mxl to v1.1.0-rc.22 ([697bf2a](https://github.com/qvest-digital/mxl-k8s/commit/697bf2a96530e1f7793620e167d9b379cef52e42))
* **gomod:** update golang.org/x/net to v0.64.0 for CVE-2026-97044 ([697bf2a](https://github.com/qvest-digital/mxl-k8s/commit/697bf2a96530e1f7793620e167d9b379cef52e42))

## [1.1.0-rc.62](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.61...api/v1.1.0-rc.62) (2026-12-03)


### Dependencies

* **gomod:** update golang.org/x/net to v0.62.0 ([#493](https://github.com/qvest-digital/mxl-k8s/issues/493)) ([fc3537e](https://github.com/qvest-digital/mxl-k8s/commit/fc3537eaa5cb6b3e1abc11a32931e30ebfe6b6dc))

## [1.1.0-rc.61](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.60...api/v1.1.0-rc.61) (2026-11-24)


### ⚠ BREAKING CHANGES

* **api:** MxlFlowMirror status drops targetInfo, lastGrainAt and lastSentAt; every gateway, agent and operator must run 1.1.0-rc.60 or later before upgrading, as the API server rejects a write naming them.

### Features

* **api:** remove the deprecated MxlFlowMirror status fields ([#480](https://github.com/qvest-digital/mxl-k8s/issues/480)) ([3104557](https://github.com/qvest-digital/mxl-k8s/commit/3104557ac7ab11175ffb0034bfb210f4546075d4))

## [1.1.0-rc.60](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.50...api/v1.1.0-rc.60) (2026-11-24)


### ⚠ BREAKING CHANGES

* **gateway:** MxlFlowMirror status.targetInfo, lastGrainAt and lastSentAt are deprecated and no longer populated; read MxlFlowMirrorTarget and the mirror heartbeat Leases, and run every gateway and agent on 1.1.0-rc.57 or later before upgrading.

### Features

* **gateway:** stop writing and reading the legacy mirror status fields ([#479](https://github.com/qvest-digital/mxl-k8s/issues/479)) ([48576aa](https://github.com/qvest-digital/mxl-k8s/commit/48576aa48575fc86013b7d3c57231db197906c91))

## [1.1.0-rc.50](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.49...api/v1.1.0-rc.50) (2026-11-24)


### Features

* **exporter:** report mirror heartbeat age per side ([#477](https://github.com/qvest-digital/mxl-k8s/issues/477)) ([08ed4e0](https://github.com/qvest-digital/mxl-k8s/commit/08ed4e06875a5b749f2a2328c90f22f16b6e179c))


### Bug Fixes

* **agent:** remove a location once its flow directory is gone ([#477](https://github.com/qvest-digital/mxl-k8s/issues/477)) ([08ed4e0](https://github.com/qvest-digital/mxl-k8s/commit/08ed4e06875a5b749f2a2328c90f22f16b6e179c))


### Performance

* **agent:** refresh lastObserved every 5 minutes, not every rescan ([#477](https://github.com/qvest-digital/mxl-k8s/issues/477)) ([08ed4e0](https://github.com/qvest-digital/mxl-k8s/commit/08ed4e06875a5b749f2a2328c90f22f16b6e179c))

## [1.1.0-rc.49](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.48...api/v1.1.0-rc.49) (2026-11-24)


### Features

* **api:** add MxlFlowMirrorTarget and mirror heartbeat Lease names ([efd7adb](https://github.com/qvest-digital/mxl-k8s/commit/efd7adb1d9accad6e2bcceb71d920d4d0a945cf0))
* **gateway:** publish target descriptors in MxlFlowMirrorTarget ([efd7adb](https://github.com/qvest-digital/mxl-k8s/commit/efd7adb1d9accad6e2bcceb71d920d4d0a945cf0))
* **gateway:** renew mirror heartbeats in Leases instead of the status ([efd7adb](https://github.com/qvest-digital/mxl-k8s/commit/efd7adb1d9accad6e2bcceb71d920d4d0a945cf0))

## [1.1.0-rc.48](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.47...api/v1.1.0-rc.48) (2026-11-22)


### Features

* **api:** name the poisoned refuse reason of an mxlfs move ([#464](https://github.com/qvest-digital/mxl-k8s/issues/464)) ([7c75db9](https://github.com/qvest-digital/mxl-k8s/commit/7c75db945b23fcccd9402b67c8d5c03cf9ad57ef))
* **api:** read the mxlfs counters of waits for missing flows ([#464](https://github.com/qvest-digital/mxl-k8s/issues/464)) ([7c75db9](https://github.com/qvest-digital/mxl-k8s/commit/7c75db945b23fcccd9402b67c8d5c03cf9ad57ef))
* **api:** tell an mxlfs view from a missing capability ([#464](https://github.com/qvest-digital/mxl-k8s/issues/464)) ([7c75db9](https://github.com/qvest-digital/mxl-k8s/commit/7c75db945b23fcccd9402b67c8d5c03cf9ad57ef))

## [1.1.0-rc.47](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.46...api/v1.1.0-rc.47) (2026-11-20)


### Features

* **api:** add mxlfs.Listed to find a flow without a lookup ([7001af2](https://github.com/qvest-digital/mxl-k8s/commit/7001af2d90b1ef9e0c633fc3262d3bda2bcc056f))


### Bug Fixes

* **agent,gateway,exporter:** list a flow before looking it up by name ([7001af2](https://github.com/qvest-digital/mxl-k8s/commit/7001af2d90b1ef9e0c633fc3262d3bda2bcc056f))

## [1.1.0-rc.46](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.45...api/v1.1.0-rc.46) (2026-11-14)


### Dependencies

* **gomod:** update go modules ([#336](https://github.com/qvest-digital/mxl-k8s/issues/336)) ([7e3f1f3](https://github.com/qvest-digital/mxl-k8s/commit/7e3f1f3a35adf3274ef56a048ddb133a6dbf1413))

## [1.1.0-rc.45](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.44...api/v1.1.0-rc.45) (2026-11-07)


### Features

* **agent:** add NUMA placement modes and the flow release loop ([c0efd3e](https://github.com/qvest-digital/mxl-k8s/commit/c0efd3e694533e23770c07d5c26abf64d1074340))
* **api:** mirror the NUMA ioctls of the mxlfs uapi ([c0efd3e](https://github.com/qvest-digital/mxl-k8s/commit/c0efd3e694533e23770c07d5c26abf64d1074340))
* **chart:** configure NUMA placement and its metrics ([c0efd3e](https://github.com/qvest-digital/mxl-k8s/commit/c0efd3e694533e23770c07d5c26abf64d1074340))
* **exporter:** export the mxlfs NUMA counters ([c0efd3e](https://github.com/qvest-digital/mxl-k8s/commit/c0efd3e694533e23770c07d5c26abf64d1074340))
* **gateway:** hold and place mirrored rings on the NICs' NUMA node ([c0efd3e](https://github.com/qvest-digital/mxl-k8s/commit/c0efd3e694533e23770c07d5c26abf64d1074340))

## [1.1.0-rc.44](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.43...api/v1.1.0-rc.44) (2026-11-06)


### Features

* **api:** describe fabric ports, flow rates and mirror placement ([#423](https://github.com/qvest-digital/mxl-k8s/issues/423)) ([f7ff416](https://github.com/qvest-digital/mxl-k8s/commit/f7ff41606c18eaf738e6fb4b0e58aedf65aa6ae0))

## [1.1.0-rc.43](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.25...api/v1.1.0-rc.43) (2026-11-05)


### ⚠ BREAKING CHANGES

* **gateway:** the gateway rejects --pacing-fraction, --pacing-chunks and --grains-in-flight, and the chart drops gateway.flags.pacingFraction, gateway.flags.pacingChunks and gateway.flags.grainsInFlight. The gateway no longer exports mxl_gateway_mirror_transfers_posted_total, mxl_gateway_mirror_transfers_in_flight, mxl_gateway_mirror_transfers_torn_total and mxl_gateway_mirror_accounting_errors_total, and mxl_gateway_mirror_transfers_total drops the outcomes failed and skipped. mxl_gateway_mirror_source_unsent_grains_total no longer reports reason="invalid": an invalid grain is sent as its header, and the target's mxl_gateway_mirror_target_invalid_grains_total{reason="invalid_from_source"} counts it. During a rolling upgrade from 1.1.0-rc.42, audio batches from a source gateway not yet upgraded into an upgraded target are rejected when the producer's sync hint is below 10 ms of samples, until both gateways run this version.

### Features

* **api:** add batch size hints to MxlFlow and MxlFlowMirror status ([#418](https://github.com/qvest-digital/mxl-k8s/issues/418)) ([6bd511b](https://github.com/qvest-digital/mxl-k8s/commit/6bd511bc2bb217333a9e0609a5b5f68a8ab3af17))
* **gateway:** create a mirror's copy with the producer's batch hints ([#415](https://github.com/qvest-digital/mxl-k8s/issues/415)) ([2fc6b5e](https://github.com/qvest-digital/mxl-k8s/commit/2fc6b5ef05e9c4f82b61b0c1602890d0d8232df7))


### Bug Fixes

* **gateway:** keep 64 receives posted at every target ([#415](https://github.com/qvest-digital/mxl-k8s/issues/415)) ([2fc6b5e](https://github.com/qvest-digital/mxl-k8s/commit/2fc6b5ef05e9c4f82b61b0c1602890d0d8232df7))
* **gateway:** poll the target again as soon as a blocking read times out ([#415](https://github.com/qvest-digital/mxl-k8s/issues/415)) ([2fc6b5e](https://github.com/qvest-digital/mxl-k8s/commit/2fc6b5ef05e9c4f82b61b0c1602890d0d8232df7))


### Code Refactoring

* **gateway:** one initiator per mirror, one transfer in flight ([#415](https://github.com/qvest-digital/mxl-k8s/issues/415)) ([2fc6b5e](https://github.com/qvest-digital/mxl-k8s/commit/2fc6b5ef05e9c4f82b61b0c1602890d0d8232df7))

## [1.1.0-rc.25](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.24...api/v1.1.0-rc.25) (2026-10-28)


### Bug Fixes

* **gateway:** stop setting an RC target up again on a source re-add ([#396](https://github.com/qvest-digital/mxl-k8s/issues/396)) ([5bb09b3](https://github.com/qvest-digital/mxl-k8s/commit/5bb09b30e513957528e50c50baa5c687d2eed121))

## [1.1.0-rc.24](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.23...api/v1.1.0-rc.24) (2026-10-28)


### Features

* **api:** add MxlFlowMirror status.targetAddedAt ([9806ee9](https://github.com/qvest-digital/mxl-k8s/commit/9806ee9f420c0e2b98a9b0b38ee0321284b19929))
* **operator:** report a redundancy set's output down with its gateway ([#382](https://github.com/qvest-digital/mxl-k8s/issues/382)) ([1bad348](https://github.com/qvest-digital/mxl-k8s/commit/1bad348680048d58548ae98e933e6617b41c750e))


### Bug Fixes

* **gateway:** log the times a source re-add was judged on ([#386](https://github.com/qvest-digital/mxl-k8s/issues/386)) ([1156128](https://github.com/qvest-digital/mxl-k8s/commit/11561280ea901ebabefc75a89c62d3921d579d4e))
* **gateway:** set an RC target up again when its source reconnects ([9806ee9](https://github.com/qvest-digital/mxl-k8s/commit/9806ee9f420c0e2b98a9b0b38ee0321284b19929))

## [1.1.0-rc.23](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.22...api/v1.1.0-rc.23) (2026-10-26)


### Features

* report a redundancy set member that stops advancing ([#371](https://github.com/qvest-digital/mxl-k8s/issues/371)) ([0715ca0](https://github.com/qvest-digital/mxl-k8s/commit/0715ca0aef8b63b045a7aab73d2cd0f97b0ed31a))

## [1.1.0-rc.22](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.21...api/v1.1.0-rc.22) (2026-10-25)


### Features

* serve MXL domains from mxlfs behind mxlfs.enabled, with redundancy sets ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))


### Bug Fixes

* **agent:** create an MxlFlow only from the Origin's copy ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))
* **agent:** refresh a flow's definition before claiming its Origin ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))
* **chart:** render no argument for an empty string flag ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))
* **gateway:** mirror an empty data grain as an empty grain ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))
* **gateway:** mirror ANC data grains by their committed length ([5aa764d](https://github.com/qvest-digital/mxl-k8s/commit/5aa764dad4aa82b5ed86c8225a0648479f185e6b))

## [1.1.0-rc.21](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.1.0-rc.20...api/v1.1.0-rc.21) (2026-09-24)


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

## [1.1.0-rc.20](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.15...api/v1.1.0-rc.20) (2026-09-23)


### ⚠ BREAKING CHANGES

* **api:** MxlDomain spec.nodeName and spec.hostPath, and the top-level status capacity, free-bytes, fanotify and lastSeen fields, are gone. spec.id and spec.directory are required. Objects in the old per-node shape are deleted by the operator.

### Features

* **agent:** materialise every MxlDomain selected for the node ([b1ac9ec](https://github.com/qvest-digital/mxl-k8s/commit/b1ac9eca2bb1ce90dedb8c5297d7778ab9161686))
* **api:** make MxlDomain the domain and write its identity to nodes ([b1ac9ec](https://github.com/qvest-digital/mxl-k8s/commit/b1ac9eca2bb1ce90dedb8c5297d7778ab9161686))
* **chart:** create MxlDomains from values and keep their ids ([b1ac9ec](https://github.com/qvest-digital/mxl-k8s/commit/b1ac9eca2bb1ce90dedb8c5297d7778ab9161686))
* **operator:** summarise MxlDomain nodes and drop the per-node shape ([b1ac9ec](https://github.com/qvest-digital/mxl-k8s/commit/b1ac9eca2bb1ce90dedb8c5297d7778ab9161686))


### Bug Fixes

* **agent:** say why an intent outside the mirrored domain is refused ([b1ac9ec](https://github.com/qvest-digital/mxl-k8s/commit/b1ac9eca2bb1ce90dedb8c5297d7778ab9161686))

## [1.0.0-rc.15](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.14...api/v1.0.0-rc.15) (2026-09-06)


### Bug Fixes

* **agent:** stop publishing a location for a flow nothing writes to ([#335](https://github.com/qvest-digital/mxl-k8s/issues/335)) ([41e1b95](https://github.com/qvest-digital/mxl-k8s/commit/41e1b95657d523a6a93327206b4775c00a5af900))
* **api:** parse a Lease name whose node name contains dashes ([#335](https://github.com/qvest-digital/mxl-k8s/issues/335)) ([41e1b95](https://github.com/qvest-digital/mxl-k8s/commit/41e1b95657d523a6a93327206b4775c00a5af900))
* **operator:** collect the flows, mirrors and leases nothing justifies ([#335](https://github.com/qvest-digital/mxl-k8s/issues/335)) ([41e1b95](https://github.com/qvest-digital/mxl-k8s/commit/41e1b95657d523a6a93327206b4775c00a5af900))

## [1.0.0-rc.14](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.13...api/v1.0.0-rc.14) (2026-09-03)


### Features

* **gateway:** report RDMA devices missing from the provider probe ([#307](https://github.com/qvest-digital/mxl-k8s/issues/307)) ([1a7f82d](https://github.com/qvest-digital/mxl-k8s/commit/1a7f82dddf54336abe140e5975f5817fe27a21bb))


### Dependencies

* **gomod:** update go modules to v0.37.0 ([#306](https://github.com/qvest-digital/mxl-k8s/issues/306)) ([bc5ae4a](https://github.com/qvest-digital/mxl-k8s/commit/bc5ae4a104632bd54477e04d8d13d70759a1ec7b))

## [1.0.0-rc.13](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.12...api/v1.0.0-rc.13) (2026-08-27)


### Dependencies

* **gomod:** update go modules ([#295](https://github.com/qvest-digital/mxl-k8s/issues/295)) ([c4e0d3c](https://github.com/qvest-digital/mxl-k8s/commit/c4e0d3c1826ee5ed3f680aa8ef1ca4930bb8281e))

## [1.0.0-rc.12](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.11...api/v1.0.0-rc.12) (2026-08-17)


### Features

* **api:** record when a flow's origin moves and what confirmed it ([#285](https://github.com/qvest-digital/mxl-k8s/issues/285)) ([0de36fc](https://github.com/qvest-digital/mxl-k8s/commit/0de36fc670ef4600d469dbb1ad98670c8cd382d3))
* emit events across the whole mirror flow lifecycle ([#285](https://github.com/qvest-digital/mxl-k8s/issues/285)) ([0de36fc](https://github.com/qvest-digital/mxl-k8s/commit/0de36fc670ef4600d469dbb1ad98670c8cd382d3))


### Bug Fixes

* **gateway:** release a source reader whose flow has no writer ([#285](https://github.com/qvest-digital/mxl-k8s/issues/285)) ([0de36fc](https://github.com/qvest-digital/mxl-k8s/commit/0de36fc670ef4600d469dbb1ad98670c8cd382d3))


### Dependencies

* **gomod:** update module github.com/stretchr/testify to v1.12.0 ([#282](https://github.com/qvest-digital/mxl-k8s/issues/282)) ([251c3ff](https://github.com/qvest-digital/mxl-k8s/commit/251c3ff8703a75546273142b7a2e3eb071cf003d))

## [1.0.0-rc.11](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.10...api/v1.0.0-rc.11) (2026-08-15)


### Features

* **gateway:** pace grain transmission and stop polling the fabric ([#275](https://github.com/qvest-digital/mxl-k8s/issues/275)) ([86655c3](https://github.com/qvest-digital/mxl-k8s/commit/86655c315f524285d7a152ae226a191ff6c07ddd))

## [1.0.0-rc.10](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.9...api/v1.0.0-rc.10) (2026-08-11)


### Bug Fixes

* judge flow activity and mirror wedges on evidence that moves ([#258](https://github.com/qvest-digital/mxl-k8s/issues/258)) ([27996eb](https://github.com/qvest-digital/mxl-k8s/commit/27996eb6b84d82ee170b8337d64d1df2ad4cf200))

## [1.0.0-rc.9](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.8...api/v1.0.0-rc.9) (2026-08-09)


### Features

* **api:** add targetAttemptCount to MxlFlowMirror status ([61ca815](https://github.com/qvest-digital/mxl-k8s/commit/61ca81526f1f79802753a14ab4a3d7477f00c530))


### Bug Fixes

* **gateway:** escalate and recover a target that cannot open ([#238](https://github.com/qvest-digital/mxl-k8s/issues/238)) ([61ca815](https://github.com/qvest-digital/mxl-k8s/commit/61ca81526f1f79802753a14ab4a3d7477f00c530)), closes [#236](https://github.com/qvest-digital/mxl-k8s/issues/236) [#237](https://github.com/qvest-digital/mxl-k8s/issues/237)

## [1.0.0-rc.8](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.7...api/v1.0.0-rc.8) (2026-08-06)


### Features

* **api:** gate provider selection on probed device counts ([8cc2965](https://github.com/qvest-digital/mxl-k8s/commit/8cc29658f1c9fe5f76c16582a8b0ae2754a1f214))
* **gateway:** publish probed providers and scope the fabric ([#227](https://github.com/qvest-digital/mxl-k8s/issues/227)) ([8cc2965](https://github.com/qvest-digital/mxl-k8s/commit/8cc29658f1c9fe5f76c16582a8b0ae2754a1f214))


### Dependencies

* **gateway:** move onto go-mxl 1.0.0-rc.14 ([8cc2965](https://github.com/qvest-digital/mxl-k8s/commit/8cc29658f1c9fe5f76c16582a8b0ae2754a1f214))

## [1.0.0-rc.7](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.6...api/v1.0.0-rc.7) (2026-08-01)


### Features

* **api:** add ReaderNotAdvancing condition reason ([37e5499](https://github.com/qvest-digital/mxl-k8s/commit/37e5499a130c77e52cee9f8b2958a0b422128d5f))


### Bug Fixes

* **gateway:** surface a source reader whose head stops advancing ([#217](https://github.com/qvest-digital/mxl-k8s/issues/217)) ([37e5499](https://github.com/qvest-digital/mxl-k8s/commit/37e5499a130c77e52cee9f8b2958a0b422128d5f))

## [1.0.0-rc.6](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.5...api/v1.0.0-rc.6) (2026-07-28)


### Miscellaneous

* **main:** release gateway 1.0.0-rc.9 ([#184](https://github.com/qvest-digital/mxl-k8s/issues/184)) ([1afb362](https://github.com/qvest-digital/mxl-k8s/commit/1afb362f196511dd746d71a6d08858520537f42c))

## [1.0.0-rc.5](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.4...api/v1.0.0-rc.5) (2026-07-27)


### Features

* **api:** share MirrorName and DefaultLeaseDuration ([b3ba4df](https://github.com/qvest-digital/mxl-k8s/commit/b3ba4df1def925b50b3659359c68a0ee218fe5c7))


### Bug Fixes

* **agent:** repoint intent mirrors when the flow origin moves ([b3ba4df](https://github.com/qvest-digital/mxl-k8s/commit/b3ba4df1def925b50b3659359c68a0ee218fe5c7))
* **agent:** report a stale Origin distinctly from an unknown flow ([b3ba4df](https://github.com/qvest-digital/mxl-k8s/commit/b3ba4df1def925b50b3659359c68a0ee218fe5c7))
* **gateway:** reap mirror finalizers orphaned by node removal ([#176](https://github.com/qvest-digital/mxl-k8s/issues/176)) ([b3ba4df](https://github.com/qvest-digital/mxl-k8s/commit/b3ba4df1def925b50b3659359c68a0ee218fe5c7))


### Dependencies

* **gomod:** update go modules to v0.36.3 ([#174](https://github.com/qvest-digital/mxl-k8s/issues/174)) ([594fb72](https://github.com/qvest-digital/mxl-k8s/commit/594fb72a4d43fa06db11ce08cc9c49b91fea678c))

## [1.0.0-rc.4](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.3...api/v1.0.0-rc.4) (2026-07-21)


### Features

* resolve mirror provider from node capabilities instead of stamping auto ([#154](https://github.com/qvest-digital/mxl-k8s/issues/154)) ([731b245](https://github.com/qvest-digital/mxl-k8s/commit/731b245d152960b1da8aba5c9ef89bbb1a3fd4a7))


### Build System

* **deps:** bump golang.org/x/net from 0.49.0 to 0.55.0 in /api and operator ([#148](https://github.com/qvest-digital/mxl-k8s/issues/148)) ([8dbbbbe](https://github.com/qvest-digital/mxl-k8s/commit/8dbbbbe1dbb4959b73555279b73093d1698ca077))

## [1.0.0-rc.3](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.2...api/v1.0.0-rc.3) (2026-07-01)


### Bug Fixes

* **gateway:** surface target-open failures in MxlFlowMirror status ([#127](https://github.com/qvest-digital/mxl-k8s/issues/127)) ([b20a1ca](https://github.com/qvest-digital/mxl-k8s/commit/b20a1ca5f52c89d8b43e694d9aca9cb82635fff6))


### Dependencies

* **gomod:** update go modules ([#123](https://github.com/qvest-digital/mxl-k8s/issues/123)) ([811033d](https://github.com/qvest-digital/mxl-k8s/commit/811033d8144c8c9bc5414322256338dac436dbce))

## [1.0.0-rc.2](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.1...api/v1.0.0-rc.2) (2026-05-27)


### Features

* **operator,gateway,agent:** harden MxlFlowMirror lifecycle ([#79](https://github.com/qvest-digital/mxl-k8s/issues/79)) ([a8aa3e3](https://github.com/qvest-digital/mxl-k8s/commit/a8aa3e306ea77e8856008d0dad57a0052331db3b))


### Bug Fixes

* **gateway:** recover targets wedged after first grain ([#87](https://github.com/qvest-digital/mxl-k8s/issues/87)) ([fe49ca3](https://github.com/qvest-digital/mxl-k8s/commit/fe49ca302296afd517118b08f3309d33b2b7a526))
* **operator:** refcount shared mirrors via OwnerReferences ([#86](https://github.com/qvest-digital/mxl-k8s/issues/86)) ([48f27c2](https://github.com/qvest-digital/mxl-k8s/commit/48f27c29af6162fe071891305f45e79abd6e0513))

## [1.0.0-rc.1](https://github.com/qvest-digital/mxl-k8s/compare/api/v1.0.0-rc.0...api/v1.0.0-rc.1) (2026-05-18)


### Features

* **api:** add v1alpha1 CRD types ([9729a59](https://github.com/qvest-digital/mxl-k8s/commit/9729a59427d470f7100b9eb4f724b5a4c2646590))


### Miscellaneous

* scaffold multi-module go workspace and CI ([11f4159](https://github.com/qvest-digital/mxl-k8s/commit/11f41597db99c5de1b47dfa7a5060ecc3090cebf))
