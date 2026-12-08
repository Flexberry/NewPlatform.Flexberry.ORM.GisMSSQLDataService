# Flexberry ORM GisMSSQLDataService Changelog
All notable changes to this project will be documented in this file.
This project adheres to [Semantic Versioning](http://semver.org/).

## [Unreleased]
### Added

### Fixed

### Changed

## [3.0.0] - 2026-12-08

### Changed
- Updated `Microsoft.Spatial` up to 7.10.0.
- Updated `NewPlatform.Flexberry.ORM` up to 8.0.0.
- Updated `NewPlatform.Flexberry.ORM.PostgresDataService` up to 8.0.0.
- Changed constructor of `GisMSSQLDataService` for Dependency Injection support (added `IBusinessServerProvider`).

## [2.1.0] - 2023-05-17
### Added
- Feature GeoDistance is implemented.
- Add Geometry type support.

### Fixed
- Fix geography-functions issues.

### Changed
- Updated `NewPlatform.Flexberry.ORM` up to `6.1.0`.
- Updated `NewPlatform.Flexberry.ORM.MSSQLDataService` up to `6.1.0`.


## [2.0.0] - 2021-06-02

### Added

* .NET Standard implementation.

## [1.0.0] - 2021-06-02

### Added

* <README.md>
* <CHANGELOG.md>
* <LICENSE.md>
* Publish source code to GitHub public repository.
* Read and write support for geography type.
* Support geography type for LINQProvider.
* Constructor overrides with security manager

### Fixed

* Update error.
* Query error.
