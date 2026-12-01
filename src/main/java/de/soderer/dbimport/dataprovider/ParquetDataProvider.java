package de.soderer.dbimport.dataprovider;

import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.UUID;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import de.soderer.parquet.ParquetColumn;
import de.soderer.parquet.ParquetFormat;
import de.soderer.parquet.ParquetReader;
import de.soderer.parquet.ParquetSchema;
import de.soderer.parquet.ParquetType;
import de.soderer.parquet.ParquetWriter;
import de.soderer.utilities.StringUtilities;
import de.soderer.utilities.Tuple;
import de.soderer.utilities.Utilities;
import de.soderer.utilities.db.data.DbColumnType;
import de.soderer.zip.TarGzUtilities;
import de.soderer.zip.Zip4jUtilities;
import de.soderer.zip.ZipUtilities;

/**
 * Data provider for Apache Parquet files. The data items are the rows of the file, the data properties are its
 * columns.
 *
 * <p>
 * Parquet is a typed format, so the values are provided typed, as needed by the import worker:
 * </p>
 * <ul>
 * <li>BOOLEAN: Boolean; INT32: Integer; INT64: Long; FLOAT, DOUBLE: Float, Double; DECIMAL: BigDecimal</li>
 * <li>STRING: String; BINARY: byte[]; UUID: String</li>
 * <li>DATE: LocalDate; TIME: LocalTime</li>
 * <li>TIMESTAMP without time zone: LocalDateTime (in the import data time zone, like all other import formats)</li>
 * <li>TIMESTAMP with time zone (adjusted to UTC): ZonedDateTime in UTC, converted into the database time zone by the
 * import worker</li>
 * </ul>
 *
 * <p>
 * A Parquet file needs random access, so an uncompressed file is read directly. A compressed import file (zip, tar.gz,
 * tgz, gz) is unpacked into a temporary file by the ParquetReader, which is deleted when the reader is closed. The data
 * is never held in memory completely: the reader holds the column chunks of the current row group and decodes one page
 * per column at a time.
 * </p>
 */
public class ParquetDataProvider extends DataProvider {
	/** Strings longer than this are created as CLOB columns */
	private static final int MAX_VARCHAR_LENGTH = 4000;

	private ParquetReader parquetReader = null;
	private List<String> dataPropertyNames = null;
	private Map<String, DbColumnType> dataTypes = null;
	private Long itemsAmount = null;

	/**
	 * Creates the data provider.
	 *
	 * @param importFilePath path of the Parquet file, optionally compressed (zip, tar.gz, tgz, gz)
	 * @param zipPassword password of a zip import file, or null
	 */
	public ParquetDataProvider(final String importFilePath, final char[] zipPassword) {
		super(false, importFilePath, zipPassword);
	}

	@Override
	public String getConfigurationLogString() {
		return super.getConfigurationLogString()
				+ "Format: Parquet" + "\n";
	}

	/**
	 * Opens a new reader for the import file. An uncompressed file is read with random access, a compressed file is
	 * unpacked into a temporary file.
	 */
	private ParquetReader openParquetReader() throws Exception {
		if (isCompressedImportFile()) {
			return new ParquetReader(getInputStream());
		} else {
			return new ParquetReader(new File(getImportFilePath()));
		}
	}

	private boolean isCompressedImportFile() {
		final String importFilePath = getImportFilePath();
		return StringUtilities.endsWithIgnoreCase(importFilePath, ".zip")
				|| StringUtilities.endsWithIgnoreCase(importFilePath, ".tar.gz")
				|| StringUtilities.endsWithIgnoreCase(importFilePath, ".tgz")
				|| StringUtilities.endsWithIgnoreCase(importFilePath, ".gz");
	}

	/**
	 * Reads the schema and the number of rows from the file footer, without reading the data.
	 */
	private void readMetaData() throws Exception {
		if (dataPropertyNames == null) {
			try (ParquetReader metaDataReader = openParquetReader()) {
				dataPropertyNames = new ArrayList<>(metaDataReader.getColumnNames());
				itemsAmount = metaDataReader.getRowCount();
			} finally {
				// Closes the stream of a compressed file
				super.close();
			}
		}
	}

	@Override
	public List<String> getAvailableDataPropertyNames() throws Exception {
		readMetaData();
		return dataPropertyNames;
	}

	@Override
	public long getItemsAmountToImport() throws Exception {
		readMetaData();
		return itemsAmount;
	}

	@Override
	public String getItemsUnitSign() throws Exception {
		return null;
	}

	/**
	 * Detects the database column types from the Parquet column types. Only the text columns are read to determine
	 * their maximum length.
	 */
	@Override
	public Map<String, DbColumnType> scanDataPropertyTypes(final Map<String, Tuple<String, String>> mapping) throws Exception {
		if (dataTypes == null) {
			final ParquetSchema schema;
			try (ParquetReader schemaReader = openParquetReader()) {
				schema = schemaReader.getSchema();
				itemsAmount = schemaReader.getRowCount();
			} finally {
				super.close();
			}

			final Map<String, DbColumnType> detectedDataTypes = new LinkedHashMap<>();
			final List<String> textColumnNames = new ArrayList<>();
			for (final ParquetColumn column : schema.getColumns()) {
				if ("file".equalsIgnoreCase(getFormatInfo(mapping, column.getName()))) {
					// The column contains the paths of files to import as blob
					detectedDataTypes.put(column.getName(), new DbColumnType("BLOB", -1, -1, -1, true, false, null));
				} else {
					final DbColumnType dbColumnType = getDbColumnType(column.getType());
					detectedDataTypes.put(column.getName(), dbColumnType);
					if (dbColumnType == null) {
						textColumnNames.add(column.getName());
					}
				}
			}

			if (!textColumnNames.isEmpty()) {
				final Map<String, Long> maxTextLengths = scanMaxTextLengths(textColumnNames);
				for (final String textColumnName : textColumnNames) {
					final long maxTextLength = maxTextLengths.get(textColumnName);
					if (maxTextLength > MAX_VARCHAR_LENGTH) {
						detectedDataTypes.put(textColumnName, new DbColumnType("CLOB", -1, -1, -1, true, false, null));
					} else {
						// At least 1, because a VARCHAR column needs a length
						detectedDataTypes.put(textColumnName, new DbColumnType("VARCHAR", Math.max(1, maxTextLength), -1, -1, true, false, null));
					}
				}
			}

			dataTypes = detectedDataTypes;
			dataPropertyNames = new ArrayList<>(detectedDataTypes.keySet());
		}

		return dataTypes;
	}

	/**
	 * Returns the database column type for a Parquet type.
	 *
	 * @return the column type, or null for text columns, whose length must be scanned
	 */
	private static DbColumnType getDbColumnType(final ParquetType parquetType) {
		switch (parquetType.getKind()) {
			case BOOLEAN:
				return new DbColumnType("BOOLEAN", -1, -1, -1, true, false, null);
			case INT32:
				return new DbColumnType("INTEGER", -1, -1, -1, true, false, null);
			case INT64:
				return new DbColumnType("BIGINT", -1, -1, -1, true, false, null);
			case FLOAT:
			case DOUBLE:
				return new DbColumnType("DOUBLE", -1, -1, -1, true, false, null);
			case DECIMAL:
				if (parquetType.getScale() == 0 && parquetType.getPrecision() <= 9) {
					return new DbColumnType("INTEGER", -1, -1, -1, true, false, null);
				} else if (parquetType.getScale() == 0 && parquetType.getPrecision() <= 18) {
					return new DbColumnType("BIGINT", -1, -1, -1, true, false, null);
				} else {
					return new DbColumnType("DECIMAL", -1, parquetType.getPrecision(), parquetType.getScale(), true, false, null);
				}
			case BINARY:
				return new DbColumnType("BLOB", -1, -1, -1, true, false, null);
			case DATE:
				return new DbColumnType("DATE", -1, -1, -1, true, false, null);
			case TIMESTAMP_MILLIS:
			case TIMESTAMP_MICROS:
			case TIMESTAMP_NANOS:
			case TIMESTAMP_MILLIS_UTC:
			case TIMESTAMP_MICROS_UTC:
			case TIMESTAMP_NANOS_UTC:
				return new DbColumnType("TIMESTAMP", -1, -1, -1, true, false, null);
			case TIME_MILLIS:
			case TIME_MICROS:
			case TIME_NANOS:
				// A new table gets a text column, because the generic table creation knows no TIME type, "HH:mm:ss.nnnnnnnnn"
				return new DbColumnType("VARCHAR", 18, -1, -1, true, false, null);
			case UUID:
				return new DbColumnType("VARCHAR", 36, -1, -1, true, false, null);
			case STRING:
			default:
				return null;
		}
	}

	/**
	 * Reads only the given text columns and returns their maximum length in bytes (UTF-8).
	 */
	private Map<String, Long> scanMaxTextLengths(final List<String> textColumnNames) throws Exception {
		final Map<String, Long> maxTextLengths = new LinkedHashMap<>();
		for (final String textColumnName : textColumnNames) {
			maxTextLengths.put(textColumnName, 0L);
		}
		try (ParquetReader textColumnsReader = openParquetReader()) {
			textColumnsReader.setColumns(textColumnNames);
			Map<String, Object> row;
			while ((row = textColumnsReader.readNextRowAsMap()) != null) {
				for (final Entry<String, Object> entry : row.entrySet()) {
					if (entry.getValue() != null) {
						final long length = entry.getValue().toString().getBytes(StandardCharsets.UTF_8).length;
						if (length > maxTextLengths.get(entry.getKey())) {
							maxTextLengths.put(entry.getKey(), length);
						}
					}
				}
			}
		} finally {
			super.close();
		}
		return maxTextLengths;
	}

	private static String getFormatInfo(final Map<String, Tuple<String, String>> mapping, final String propertyName) {
		if (mapping != null) {
			for (final Tuple<String, String> mappingValue : mapping.values()) {
				if (mappingValue.getFirst().equals(propertyName) && StringUtilities.isNotBlank(mappingValue.getSecond())) {
					return mappingValue.getSecond();
				}
			}
		}
		return null;
	}

	@Override
	public Map<String, Object> getNextItemData() throws Exception {
		if (parquetReader == null) {
			parquetReader = openParquetReader();
		}

		final Map<String, Object> row = parquetReader.readNextRowAsMap();
		if (row == null) {
			return null;
		}

		for (final Entry<String, Object> entry : row.entrySet()) {
			entry.setValue(convertValue(entry.getValue()));
		}
		return row;
	}

	/**
	 * Converts a value of the Parquet reader into a type handled by the import worker.
	 */
	private static Object convertValue(final Object value) {
		if (value instanceof Instant) {
			// Timestamp adjusted to UTC, the import worker converts it into the database time zone
			return ((Instant) value).atZone(ZoneOffset.UTC);
		} else if (value instanceof UUID) {
			return value.toString();
		} else {
			return value;
		}
	}

	@Override
	public void close() {
		if (parquetReader != null) {
			try {
				parquetReader.close();
			} catch (final Exception e) {
				e.printStackTrace();
			}
			parquetReader = null;
		}
		super.close();
	}

	@Override
	public File filterDataItems(final List<Integer> indexList, final String fileSuffix) throws Exception {
		OutputStream outputStream = null;
		File tempFile = null;
		try {
			// The reader of the import run may still be open at this point, so read the file again from the start
			close();

			File filteredDataFile;
			if (StringUtilities.endsWithIgnoreCase(getImportFilePath(), ".zip")) {
				filteredDataFile = new File(getImportFilePath() + "." + fileSuffix + ".parquet.zip");
				outputStream = ZipUtilities.openNewZipOutputStream(filteredDataFile, null);
				((ZipOutputStream) outputStream).putNextEntry(new ZipEntry(new File(getImportFilePath() + "." + fileSuffix + ".parquet").getName()));
			} else if (StringUtilities.endsWithIgnoreCase(getImportFilePath(), ".tar.gz")) {
				filteredDataFile = new File(getImportFilePath() + "." + fileSuffix + ".parquet.tar.gz");
				tempFile = File.createTempFile(new File(getImportFilePath()).getName(), fileSuffix);
				outputStream = new FileOutputStream(tempFile);
			} else if (StringUtilities.endsWithIgnoreCase(getImportFilePath(), ".tgz")) {
				filteredDataFile = new File(getImportFilePath() + "." + fileSuffix + ".parquet.tgz");
				tempFile = File.createTempFile(new File(getImportFilePath()).getName(), fileSuffix);
				outputStream = new FileOutputStream(tempFile);
			} else if (StringUtilities.endsWithIgnoreCase(getImportFilePath(), ".gz")) {
				filteredDataFile = new File(getImportFilePath() + "." + fileSuffix + ".parquet.gz");
				outputStream = new GZIPOutputStream(new FileOutputStream(filteredDataFile));
			} else {
				filteredDataFile = new File(getImportFilePath() + "." + fileSuffix + ".parquet");
				outputStream = new FileOutputStream(filteredDataFile);
			}

			final Set<Integer> indexSet = new HashSet<>(indexList);
			try (ParquetReader filterReader = openParquetReader();
					ParquetWriter parquetWriter = new ParquetWriter(outputStream, filterReader.getSchema(), new ParquetFormat())) {
				// The writer closes the output stream
				outputStream = null;
				// The item indices are 1-based (like in the other data providers), so count before checking
				int count = 0;
				List<Object> row;
				while ((row = filterReader.readNextRow()) != null) {
					count++;
					if (indexSet.contains(count)) {
						parquetWriter.writeValues(row);
					}
				}
			}

			if (StringUtilities.endsWithIgnoreCase(getImportFilePath(), ".zip") && zipPassword != null) {
				Zip4jUtilities.createPasswordSecuredZipFile(filteredDataFile.getAbsolutePath(), zipPassword, false);
			} else if (StringUtilities.endsWithIgnoreCase(getImportFilePath(), ".tar.gz")) {
				TarGzUtilities.compress(filteredDataFile, tempFile, new File(getImportFilePath()).getName() + "." + fileSuffix);
			} else if (StringUtilities.endsWithIgnoreCase(getImportFilePath(), ".tgz")) {
				TarGzUtilities.compress(filteredDataFile, tempFile, new File(getImportFilePath()).getName() + "." + fileSuffix);
			}

			return filteredDataFile;
		} finally {
			close();
			Utilities.closeQuietly(outputStream);
			if (tempFile != null && tempFile.exists()) {
				tempFile.delete();
				tempFile = null;
			}
		}
	}
}
