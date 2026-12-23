-- =============================================================================
-- Verified Nielsen Business Database Schema (8 Core Tables)
-- =============================================================================
-- Recovered directly via SHOW CREATE TABLE from verified local MySQL schema
-- (onix_nelson_5hr_test). Run manually on target Business DB only.
-- No column types, lengths, indexes, constraints, or defaults were invented.
-- =============================================================================

CREATE TABLE IF NOT EXISTS `tab_metadata_nielsen` (
  `ISBN13` varchar(32) COLLATE utf8mb4_unicode_ci NOT NULL,
  `Weight` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Publisher` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Title` text COLLATE utf8mb4_unicode_ci,
  PRIMARY KEY (`ISBN13`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `tab_metadata_extra_nielsen` (
  `ISBN13` varchar(32) COLLATE utf8mb4_unicode_ci NOT NULL,
  `Language` varchar(128) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Image_Link` text COLLATE utf8mb4_unicode_ci,
  `Imprint` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `PublisherDate` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `NOP` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Height` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Width` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Thickness` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Country_Of_Origin` varchar(128) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Binding` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Product_Composition` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Publishing_Status` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Short_Description` mediumtext COLLATE utf8mb4_unicode_ci,
  `Long_Description` mediumtext COLLATE utf8mb4_unicode_ci,
  `Author` text COLLATE utf8mb4_unicode_ci,
  `Edition_Number` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `ISBN10` varchar(32) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Audience` mediumtext COLLATE utf8mb4_unicode_ci,
  `About_the_Author` mediumtext COLLATE utf8mb4_unicode_ci,
  PRIMARY KEY (`ISBN13`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `tab_metadata_extra_non_physical_books_nielsen` (
  `ISBN13` varchar(32) COLLATE utf8mb4_unicode_ci NOT NULL,
  `Language` varchar(128) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Image_Link` text COLLATE utf8mb4_unicode_ci,
  `Imprint` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `PublisherDate` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `NOP` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Height` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Width` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Thickness` varchar(64) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Country_Of_Origin` varchar(128) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Binding` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Product_Composition` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Publishing_Status` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Short_Description` mediumtext COLLATE utf8mb4_unicode_ci,
  `Long_Description` mediumtext COLLATE utf8mb4_unicode_ci,
  `Author` text COLLATE utf8mb4_unicode_ci,
  `Edition_Number` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `ISBN10` varchar(32) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Audience` mediumtext COLLATE utf8mb4_unicode_ci,
  `About_the_Author` mediumtext COLLATE utf8mb4_unicode_ci,
  `Country_Allowed_To_List` text COLLATE utf8mb4_unicode_ci,
  PRIMARY KEY (`ISBN13`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `tab_product_supply_nielsen` (
  `ISBN13` varchar(32) COLLATE utf8mb4_unicode_ci NOT NULL,
  `MarketCountries` varchar(500) COLLATE utf8mb4_unicode_ci NOT NULL,
  `Market_Publishing_Status` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Market_Date_Role` varchar(128) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Market_Date` date DEFAULT NULL,
  `Supplier_Name` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Supplier_Role` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Product_Availability` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `updated_at` timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`ISBN13`,`MarketCountries`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `tab_product_category_nielsen` (
  `Product_ID` int NOT NULL AUTO_INCREMENT,
  `ISBN13` varchar(32) COLLATE utf8mb4_unicode_ci NOT NULL,
  PRIMARY KEY (`Product_ID`),
  UNIQUE KEY `uq_category_isbn13` (`ISBN13`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `tab_product_category_bisac_nielsen` (
  `Product_ID` int NOT NULL,
  `SubjectSchemeIdentifier` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `SubjectCode` varchar(128) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Product_Category` varchar(500) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  UNIQUE KEY `uq_bisac_pid_scheme_code` (`Product_ID`,`SubjectSchemeIdentifier`,`SubjectCode`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `tab_product_category_thema_nielsen` (
  `Product_ID` int NOT NULL,
  `SubjectSchemeIdentifier` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `SubjectCode` varchar(128) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Product_Category` varchar(500) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  UNIQUE KEY `uq_thema_pid_scheme_code` (`Product_ID`,`SubjectSchemeIdentifier`,`SubjectCode`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `tab_salerights_nielsen` (
  `ISBN13` varchar(32) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `UK_ALLOWED` varchar(8) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `UK_TITLE_CONFLICT` varchar(8) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `Col_01` text COLLATE utf8mb4_unicode_ci,
  `Col_02` text COLLATE utf8mb4_unicode_ci,
  `Col_03` text COLLATE utf8mb4_unicode_ci,
  `Col_04` text COLLATE utf8mb4_unicode_ci,
  `Col_05` text COLLATE utf8mb4_unicode_ci,
  `Col_06` text COLLATE utf8mb4_unicode_ci,
  `Region` text COLLATE utf8mb4_unicode_ci,
  `FILENAME` varchar(255) COLLATE utf8mb4_unicode_ci DEFAULT NULL,
  `UPDATED_AT` datetime DEFAULT NULL,
  UNIQUE KEY `uq_salerights_isbn13` (`ISBN13`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
