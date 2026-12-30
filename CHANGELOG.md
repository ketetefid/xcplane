# Changelog

## [0.7.0] - 2026-12-30

### Added

- Version monitoring, and notifying of an available update in `xcplane status`

## [0.6.0] - 2026-12-26

### Added

- `xcplane show` as a subcommand to show the currently monitored cloud

## [0.5.1] - 2026-12-24

### Fixed

- Fixed another race condition in ACME Ansible task

## [0.5.0] - 2026-12-24

### Added

- `xcplane status` now shows the reconciliation state of cloud, too

### Fixed

- Initial solo TXT cleanup in ACME task does not create a race condition anymore

## [0.4.1] - 2026-12-22

### Fixed

- IPv6 stack must be enabled in managed servers, and is now checked before a full setup

## [0.4.0] - 2026-12-21

### Changed

- Reconciliation success is now evaluated on a per-server basis rather than across the cloud as a whole

## [0.3.1] - 2026-12-11

### Fixed

- Restoration of the last firewall state in case of a system restart or crash

## [0.3.0] - 2026-12-05

### Added

- Rollback support for failed full setup

## [0.2.1] - 2026-09-07

### Fixed

- Proper sync/async handling in `perform_server_destruction` & `get_cloud_clients`

### Changed

- Better variable naming for code readability

## [0.2.0] - 2026-09-02

### Added

- Handling port conflict with existing local services before full setup or Rebase
- Server destruction and conversion from Production to Offgrid as a developer tool
- Enhancements to full setup process

### Changed

- Replacing deprecated apt_repository module in Ansible
- Code cleanup

## [0.1.3] - 2026-08-27

### Added

- More robust handling of backup directories

## [0.1.2] - 2026-08-26

### Fixed

- nftables config should not have blank lines in set definitions

## [0.1.1] - 2026-08-24

### Fixed

- ACME DNS records cleanup

## [0.1.0] - 2026-08-22

### Added

- First public release of xcplane
- Quickstart video
- The base of documentation
