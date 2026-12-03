package de.soderer.dbimport;

import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.GridLayout;
import java.awt.Image;
import java.awt.Insets;
import java.awt.event.ActionEvent;
import java.awt.event.ActionListener;
import java.awt.event.KeyAdapter;
import java.awt.event.KeyEvent;
import java.awt.image.BufferedImage;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;
import java.util.function.Consumer;

import javax.imageio.ImageIO;
import javax.swing.BorderFactory;
import javax.swing.Box;
import javax.swing.BoxLayout;
import javax.swing.ImageIcon;
import javax.swing.JCheckBox;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JPasswordField;
import javax.swing.JScrollPane;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import javax.swing.WindowConstants;

import de.soderer.applicationbase.ApplicationConfigurationProperties;
import de.soderer.applicationbase.ApplicationUpdateUtilities;
import de.soderer.applicationbase.modern.ApplicationConfigurationDialog;
import de.soderer.applicationbase.modern.SecurePreferencesDialog;
import de.soderer.applicationbase.modern.UpdateableGuiApplication;
import de.soderer.dbimport.DbImportDefinition.DataType;
import de.soderer.dbimport.DbImportDefinition.DuplicateMode;
import de.soderer.dbimport.DbImportDefinition.ImportMode;
import de.soderer.network.NetworkUtilities;
import de.soderer.network.trustmanager.TrustManagerUtilities;
import de.soderer.swing.FileDropSupport;
import de.soderer.swing.SwingDialogUtilities;
import de.soderer.swing.modern.Button;
import de.soderer.swing.modern.ButtonStyle;
import de.soderer.swing.modern.Card;
import de.soderer.swing.modern.DialogStyle;
import de.soderer.swing.modern.DropDown;
import de.soderer.swing.modern.DualProgressDialog;
import de.soderer.swing.modern.GradientHeader;
import de.soderer.swing.modern.IconKind;
import de.soderer.swing.modern.ModernUi;
import de.soderer.swing.modern.ProgressDialog;
import de.soderer.swing.modern.QuestionDialog;
import de.soderer.utilities.ConfigurationProperties;
import de.soderer.utilities.DateUtilities;
import de.soderer.utilities.ExceptionUtilities;
import de.soderer.utilities.FileUtilities;
import de.soderer.utilities.IoUtilities;
import de.soderer.utilities.LangResources;
import de.soderer.utilities.Result;
import de.soderer.utilities.StringSplitter;
import de.soderer.utilities.StringUtilities;
import de.soderer.utilities.Utilities;
import de.soderer.utilities.VersionInfo;
import de.soderer.utilities.db.DbUtilities;
import de.soderer.utilities.db.data.DbColumnType;
import de.soderer.utilities.db.data.DbVendor;
import de.soderer.utilities.db.utilities.CaseInsensitiveMap;

/**
 * The GUI for DbImport.
 *
 * @serial exclude
 */
public class DbImportGui extends UpdateableGuiApplication {
	/** Width of the input components of the parameter form */
	private static final int FIELD_WIDTH = 280;

	/** Minimum height of multi-line input components */
	private static final int MIN_TEXT_AREA_HEIGHT = 46;

	/** Width and height of the small buttons next to input fields */
	private static final int FIELD_BUTTON_SIZE = 30;

	/** The Constant serialVersionUID. */
	private static final long serialVersionUID = 5969613637206441880L;

	/**
	 * KeyStore file of the application in the user's configuration directory.
	 */
	public static final File KEYSTORE_FILE = new File(System.getProperty("user.home") + File.separator + "." + DbImport.APPLICATION_NAME + File.separator + "." + DbImport.APPLICATION_NAME + ".keystore");

	private final ApplicationConfigurationProperties applicationConfiguration;

	/** The database type combo. */
	private final DropDown dbTypeCombo;

	private final Button connectionCheckButton;

	/** The host field. */
	private final JTextField hostField;

	/** The database name field. */
	private final JTextField dbNameField;

	/** The user field. */
	private final JTextField userField;

	/** The password field. */
	private final JPasswordField passwordField;

	/** The secure connection box. */
	private final JCheckBox secureConnectionBox;

	/** The trustStoreFile field. */
	private final JTextField trustStoreFilePathField;

	/** The trustStorePassword field. */
	private final JPasswordField trustStorePasswordField;

	private final Button trustStoreFileButton;

	private final Button createTrustStoreFileButton;

	/** The batchBlockSize field. */
	private final JTextField batchBlockSizeField;

	/** The tablename field. */
	private final JTextField tableNameField;

	/** The data type combo. */
	private final DropDown dataTypeCombo;

	/** The file log box. */
	private final JCheckBox fileLogBox;

	private final JCheckBox inlineDataBox;

	/** The importFilePath field. */
	private final JTextArea importFilePathOrDataField;

	/** The zipPassword field. */
	private final JPasswordField zipPasswordField;

	/** The kdbxPassword field. */
	private final JPasswordField kdbxPasswordField;

	private final JTextField dataPathField;

	private final JTextField structureFilePathField;

	private final Button structureFileButton;

	private final Button createCompleteStructureFileButton;

	private final JTextField schemaFilePathField;

	private final Button schemaFileButton;

	/** The separator combo. */
	private final DropDown separatorCombo;

	/** The string quote combo. */
	private final DropDown stringQuoteCombo;

	/** The escape string quote combo. */
	private final DropDown escapeStringQuoteCombo;

	/** The checkbox to toggle interpretation of escape sequences (e.g. \n, \t) in csv string values. */
	private final JCheckBox interpretEscapeSequencesBox;

	/** The null value string combo. */
	private final DropDown nullValueStringCombo;

	/** The encoding combo. */
	private final DropDown encodingCombo;

	private final JTextField keyColumnsField;

	/** The mapping field. */
	private final JTextArea mappingField;

	/** The additionalInsertValues field. */
	private final JTextArea additionalInsertValuesField;

	/** The additionalUpdateValues field. */
	private final JTextArea additionalUpdateValuesField;

	/** The field for databases timezone */
	private final DropDown databaseTimezoneCombo;

	/** The field for datafiles timezone */
	private final DropDown importDataTimezoneCombo;

	/** The no headers box. */
	private final JCheckBox noHeadersBox;

	private final JCheckBox allowUnderfilledLinesBox;

	private final JCheckBox removeSurplusEmptyTrailingColumnsBox;

	private final JCheckBox createTableBox;

	private final JCheckBox onlyCommitOnFullSuccessBox;

	private final JCheckBox createNewIndexIfNeededBox;

	private final JCheckBox deactivateForeignKeyConstraintsBox;

	private final JCheckBox deactivateTriggersBox;

	private final JCheckBox updateWithNullDataBox;

	private final JCheckBox trimDataBox;

	private final JCheckBox logErroneousDataBox;

	private final JCheckBox noSingleModeBox;

	private final DropDown importModeCombo;

	private final DropDown duplicateModeCombo;

	private final Button mappingButton;

	/** The field for DateFormat */
	private final JTextField importDateFormatField;

	/** The field for DateTimeFormat */
	private final JTextField importDateTimeFormatField;

	/** The temporary preferences password. */
	private char[] temporaryPreferencesPassword = null;

	/**
	 * Instantiates a new database csv import gui.
	 *
	 * @param dbImportDefinition
	 *            the database csv import definition
	 * @throws Exception
	 *             the exception
	 */
	public DbImportGui(final DbImportDefinition dbImportDefinition) throws Exception {
		super(DbImport.APPLICATION_NAME, DbImport.VERSION, KEYSTORE_FILE);

		setTitle(DbImport.APPLICATION_NAME + " (Version " + DbImport.VERSION.toString() + ")");

		applicationConfiguration = new ApplicationConfigurationProperties(DbImport.APPLICATION_NAME, true);
		DbImportGui.setupDefaultConfig(applicationConfiguration);
		if ("de".equalsIgnoreCase(applicationConfiguration.get(ConfigurationProperties.CONFIG_KEY_LANGUAGE))) {
			Locale.setDefault(Locale.GERMAN);
		} else {
			Locale.setDefault(Locale.ENGLISH);
		}

		if (dailyUpdateCheckIsPending()) {
			setDailyUpdateCheckStatus(true);
			try {
				if (ApplicationUpdateUtilities.checkForNewVersionAvailable( DbImport.VERSIONINFO_DOWNLOAD_URL, applicationConfiguration.getProxyConfiguration(), DbImport.APPLICATION_NAME, VersionInfo.getApplicationVersion()) != null) {
					final List<String> appParameters = new ArrayList<>();
					appParameters.add("gui");
					ApplicationUpdateUtilities.executeUpdate(this, DbImport.VERSIONINFO_DOWNLOAD_URL, applicationConfiguration.getProxyConfiguration(), DbImport.APPLICATION_NAME, DbImport.VERSION, DbImport.TRUSTED_UPDATE_CA_CERTIFICATES, null, null, appParameters, true, false);
				}
			} catch (final Exception e) {
				new QuestionDialog(this, DbImport.APPLICATION_NAME + " " + LangResources.get("updateCheck") + " ERROR", LangResources.get("error.cannotCheckForUpdate") + "\n" + "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
			}
		}

		try (InputStream imageIconStream = getClass().getClassLoader().getResourceAsStream("DbImport_Icon.png")) {
			final BufferedImage imageIcon = ImageIO.read(imageIconStream);
			setIconImage(imageIcon);
		}

		final DbImportGui dbImportGui = this;

		setLocationRelativeTo(null);

		setDefaultCloseOperation(WindowConstants.EXIT_ON_CLOSE);

		// Parameter Panel
		final JPanel parameterPanel = new JPanel();
		parameterPanel.setLayout(new BoxLayout(parameterPanel, BoxLayout.LINE_AXIS));

		// Mandatory parameter Panel
		final JPanel mandatoryParameterPanel = new JPanel();
		mandatoryParameterPanel.setLayout(new BoxLayout(mandatoryParameterPanel, BoxLayout.PAGE_AXIS));

		// DBType Pane
		final JPanel dbTypePanel = new JPanel();
		dbTypePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel dbTypeLabel = new JLabel(LangResources.get("dbtype"));
		dbTypePanel.add(dbTypeLabel);
		dbTypeCombo = new DropDown();
		dbTypeCombo.setToolTipText(LangResources.get("dbtype_help"));
		// Fixed list: no custom values (like the former non-editable combo box)
		dbTypeCombo.setCaseSensitive(false);
		dbTypeCombo.setMatchMode(DropDown.MatchMode.CONTAINS);
		dbTypeCombo.setAllowCustomValues(false);
		for (final DbVendor dbVendor : DbVendor.values()) {
			dbTypeCombo.addItem(dbVendor.toString());
		}
		// The former combo box preselected the first item automatically, DropDown does not
		dbTypeCombo.setText(dbTypeCombo.getItems()[0]);
		dbTypeCombo.addActionListener(event -> checkButtonStatus());
		dbTypePanel.add(dbTypeCombo, BorderLayout.EAST);

		connectionCheckButton = new Button(LangResources.get("connectionCheck"), IconKind.CHECK, ButtonStyle.SECONDARY);
		connectionCheckButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try (Connection connection = DbUtilities.createConnection(getConfigurationAsDefinition(), false)) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " OK", "OK").withDialogStyle(DialogStyle.INFORMATION).withBackgroundColor(ModernUi.SUCCESS_LIGHT).open();
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		dbTypePanel.add(connectionCheckButton);

		mandatoryParameterPanel.add(dbTypePanel);

		// Host Panel
		final JPanel hostPanel = new JPanel();
		hostPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel hostLabel = new JLabel(LangResources.get("host"));
		hostPanel.add(hostLabel);
		hostField = new JTextField();
		hostField.setToolTipText(LangResources.get("host_help"));
		hostField.setPreferredSize(new Dimension(200, hostField.getPreferredSize().height));
		hostField.addKeyListener(new KeyAdapter() {
			@Override
			public void keyReleased(final KeyEvent event) {
				checkButtonStatus();
			}
		});
		hostPanel.add(hostField);
		mandatoryParameterPanel.add(hostPanel);

		// Database name Panel
		final JPanel dbNamePanel = new JPanel();
		dbNamePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel dbNameLabel = new JLabel(LangResources.get("dbname"));
		dbNamePanel.add(dbNameLabel);
		dbNameField = new JTextField();
		dbNameField.setToolTipText(LangResources.get("dbname_help"));
		dbNameField.setPreferredSize(new Dimension(200, dbNameField.getPreferredSize().height));
		dbNameField.addKeyListener(new KeyAdapter() {
			@Override
			public void keyReleased(final KeyEvent event) {
				checkButtonStatus();
			}
		});
		dbNamePanel.add(dbNameField);
		// Database file (SQLite, HSQL) or directory (Derby) can be dropped from the file manager
		FileDropSupport.install(dbNameField, FileDropSupport.Accept.FILES_AND_DIRECTORIES, droppedFile -> checkButtonStatus());
		mandatoryParameterPanel.add(dbNamePanel);

		// User Panel
		final JPanel userPanel = new JPanel();
		userPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel userLabel = new JLabel(LangResources.get("user"));
		userPanel.add(userLabel);
		userField = new JTextField();
		userField.setToolTipText(LangResources.get("user_help"));
		userField.setPreferredSize(new Dimension(200, userField.getPreferredSize().height));
		userField.addKeyListener(new KeyAdapter() {
			@Override
			public void keyReleased(final KeyEvent event) {
				checkButtonStatus();
			}
		});
		userPanel.add(userField);
		mandatoryParameterPanel.add(userPanel);

		// Password Panel
		final JPanel passwordPanel = new JPanel();
		passwordPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel passwordLabel = new JLabel(LangResources.get("password"));
		passwordPanel.add(passwordLabel);
		passwordField = new JPasswordField();
		passwordField.setToolTipText(LangResources.get("password_help"));
		passwordField.setPreferredSize(new Dimension(200, passwordField.getPreferredSize().height));
		passwordField.addKeyListener(new KeyAdapter() {
			@Override
			public void keyReleased(final KeyEvent event) {
				checkButtonStatus();
			}
		});
		passwordPanel.add(passwordField);
		mandatoryParameterPanel.add(passwordPanel);

		// SecureConnection Panel
		final JPanel secureConnectionPanel = new JPanel();
		secureConnectionPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel secureConnectionLabel = new JLabel(LangResources.get("secureConnection"));
		secureConnectionPanel.add(secureConnectionLabel);
		secureConnectionBox = new JCheckBox();
		secureConnectionBox.setToolTipText(LangResources.get("secureConnection_help"));
		secureConnectionBox.setPreferredSize(new Dimension(200, secureConnectionBox.getPreferredSize().height));
		secureConnectionBox.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent e) {
				checkButtonStatus();
			}
		});
		secureConnectionPanel.add(secureConnectionBox);
		mandatoryParameterPanel.add(secureConnectionPanel);

		// TrustStoreFile Panel
		final JPanel trustStoreFilePathPanel = new JPanel();
		trustStoreFilePathPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel trustStoreFilePathLabel = new JLabel(LangResources.get("trustStoreFile"));
		trustStoreFilePathPanel.add(trustStoreFilePathLabel);
		trustStoreFilePathField = new JTextField();
		trustStoreFilePathField.setToolTipText(LangResources.get("trustStoreFile_help"));
		trustStoreFilePathField.setPreferredSize(new Dimension(130, trustStoreFilePathField.getPreferredSize().height));
		trustStoreFilePathField.addKeyListener(new KeyAdapter() {
			@Override
			public void keyReleased(final KeyEvent event) {
				checkButtonStatus();
			}
		});
		trustStoreFilePathPanel.add(trustStoreFilePathField);
		FileDropSupport.install(trustStoreFilePathField, FileDropSupport.Accept.FILES, droppedFile -> checkButtonStatus());

		trustStoreFileButton = createFieldButton(IconKind.FOLDER, LangResources.get("browse"));
		trustStoreFileButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					final File trustStoreFile = selectFile(trustStoreFilePathField.getText(), LangResources.get("trustStoreFile"));
					if (trustStoreFile != null) {
						trustStoreFilePathField.setText(trustStoreFile.getAbsolutePath());
						checkButtonStatus();
					}
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		trustStoreFilePathPanel.add(trustStoreFileButton);

		createTrustStoreFileButton = createFieldButton(IconKind.PLUS, null);
		createTrustStoreFileButton.setToolTipText(LangResources.get("createTrustStoreFile_help"));
		createTrustStoreFileButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					if (StringUtilities.isBlank((trustStoreFilePathField.getText()))) {
						final File trustStoreFile = selectFile(trustStoreFilePathField.getText(), LangResources.get("trustStoreFile"));
						if (trustStoreFile != null) {
							trustStoreFilePathField.setText(trustStoreFile.getAbsolutePath());
						}
					}

					if (StringUtilities.isNotBlank((trustStoreFilePathField.getText()))) {
						if (new File(trustStoreFilePathField.getText()).exists()) {
							new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + "File already exists: '" + trustStoreFilePathField.getText() + "'").withDialogStyle(DialogStyle.ERROR).open();
						} else {
							TrustManagerUtilities.createTrustStoreFile(hostField.getText(), DbVendor.getDbVendorByName(getRequiredSelectedItem(dbTypeCombo, "dbtype")).getDefaultPort(), new File(trustStoreFilePathField.getText()), trustStorePasswordField.getPassword(), null);
							new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " OK", "OK").withDialogStyle(DialogStyle.INFORMATION).withBackgroundColor(ModernUi.SUCCESS_LIGHT).open();
							checkButtonStatus();
						}
					}
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		trustStoreFilePathPanel.add(createTrustStoreFileButton);
		mandatoryParameterPanel.add(trustStoreFilePathPanel);

		// TrustStorePassword Panel
		final JPanel trustStorePasswordPanel = new JPanel();
		trustStorePasswordPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel trustStorePasswordLabel = new JLabel(LangResources.get("trustStorePassword"));
		trustStorePasswordPanel.add(trustStorePasswordLabel);
		trustStorePasswordField = new JPasswordField();
		trustStorePasswordField.setToolTipText(LangResources.get("trustStorePassword_help"));
		trustStorePasswordField.setPreferredSize(new Dimension(200, trustStorePasswordField.getPreferredSize().height));
		trustStorePasswordField.addKeyListener(new KeyAdapter() {
			@Override
			public void keyReleased(final KeyEvent event) {
				checkButtonStatus();
			}
		});
		trustStorePasswordPanel.add(trustStorePasswordField);
		mandatoryParameterPanel.add(trustStorePasswordPanel);

		// TableName Panel
		final JPanel tableNamePanel = new JPanel();
		tableNamePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel tableNameLabel = new JLabel(LangResources.get("tableName"));
		tableNamePanel.add(tableNameLabel);
		tableNameField = new JTextField();
		tableNameField.setToolTipText(LangResources.get("tableName_help"));
		tableNameField.setPreferredSize(new Dimension(200, tableNameField.getPreferredSize().height));
		tableNamePanel.add(tableNameField);
		mandatoryParameterPanel.add(tableNamePanel);

		// Import type Pane
		final JPanel dataTypePanel = new JPanel();
		dataTypePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel dataTypeLabel = new JLabel(LangResources.get("dataType"));
		dataTypePanel.add(dataTypeLabel);
		dataTypeCombo = new DropDown();
		dataTypeCombo.setToolTipText(LangResources.get("dataType_help"));
		dataTypeCombo.setPreferredSize(new Dimension(200, dataTypeCombo.getPreferredSize().height));
		// Fixed list: no custom values (like the former non-editable combo box)
		dataTypeCombo.setCaseSensitive(false);
		dataTypeCombo.setMatchMode(DropDown.MatchMode.CONTAINS);
		dataTypeCombo.setAllowCustomValues(false);
		dataTypeCombo.addItem(LangResources.get("byFileExtension"));
		for (final DataType dataType : DataType.values()) {
			dataTypeCombo.addItem(dataType.toString());
		}
		dataTypeCombo.setText(dataTypeCombo.getItems()[0]);
		dataTypeCombo.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				checkButtonStatus();
			}
		});
		dataTypePanel.add(dataTypeCombo, BorderLayout.EAST);
		mandatoryParameterPanel.add(dataTypePanel);

		// Inputpath Panel
		final JPanel importFilePathPanel = new JPanel();
		importFilePathPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel inputFilePathLabel = new JLabel(LangResources.get("importFilePath"));
		importFilePathPanel.add(inputFilePathLabel);
		importFilePathOrDataField = new JTextArea();
		importFilePathOrDataField.setToolTipText(LangResources.get("importFilePath_help"));
		final JScrollPane importFilePathOrDataScrollpane = new JScrollPane(importFilePathOrDataField);
		importFilePathOrDataScrollpane.setPreferredSize(new Dimension(175, 50));
		importFilePathPanel.add(importFilePathOrDataScrollpane);
		// Same as the browse button: a dropped file is no inline data
		FileDropSupport.install(importFilePathOrDataField, FileDropSupport.Accept.FILES, new Consumer<File>() {
			@Override
			public void accept(final File droppedFile) {
				inlineDataBox.setSelected(false);
			}
		});
		mandatoryParameterPanel.add(importFilePathPanel);

		final Button browseButton = createFieldButton(IconKind.FOLDER, LangResources.get("browse"));
		browseButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					final File importFile = selectFile(importFilePathOrDataField.getText(), LangResources.get("importFilePath"));
					if (importFile != null) {
						importFilePathOrDataField.setText(importFile.getAbsolutePath());
						inlineDataBox.setSelected(false);
					}
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		importFilePathPanel.add(browseButton);

		// zipPassword panel
		final JPanel zipPasswordPanel = new JPanel();
		zipPasswordPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel zipPasswordLabel = new JLabel(LangResources.get("zipPassword"));
		zipPasswordPanel.add(zipPasswordLabel);
		zipPasswordField = new JPasswordField();
		zipPasswordField.setToolTipText(LangResources.get("zipPassword_help"));
		zipPasswordField.setPreferredSize(new Dimension(200, zipPasswordField.getPreferredSize().height));
		zipPasswordField.addKeyListener(new KeyAdapter() {
			@Override
			public void keyReleased(final KeyEvent event) {
				checkButtonStatus();
			}
		});
		zipPasswordPanel.add(zipPasswordField);
		mandatoryParameterPanel.add(zipPasswordPanel);

		// kdbxPassword panel
		final JPanel kdbxPasswordPanel = new JPanel();
		kdbxPasswordPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel kdbxPasswordLabel = new JLabel(LangResources.get("kdbxPassword"));
		kdbxPasswordPanel.add(kdbxPasswordLabel);
		kdbxPasswordField = new JPasswordField();
		kdbxPasswordField.setToolTipText(LangResources.get("kdbxPassword_help"));
		kdbxPasswordField.setPreferredSize(new Dimension(200, kdbxPasswordField.getPreferredSize().height));
		kdbxPasswordField.addKeyListener(new KeyAdapter() {
			@Override
			public void keyReleased(final KeyEvent event) {
				checkButtonStatus();
			}
		});
		kdbxPasswordPanel.add(kdbxPasswordField);
		mandatoryParameterPanel.add(kdbxPasswordPanel);

		// Data path panel
		final JPanel dataPathPanel = new JPanel();
		dataPathPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel dataPathLabel = new JLabel(LangResources.get("dataPath"));
		dataPathPanel.add(dataPathLabel);
		dataPathField = new JTextField();
		dataPathField.setToolTipText(LangResources.get("dataPath_help"));
		dataPathField.setPreferredSize(new Dimension(200, dataPathField.getPreferredSize().height));
		dataPathPanel.add(dataPathField);
		mandatoryParameterPanel.add(dataPathPanel);

		// Structure file panel
		final JPanel structureFilePathPanel = new JPanel();
		structureFilePathPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel structureFilePathLabel = new JLabel(LangResources.get("structureFilePath"));
		structureFilePathPanel.add(structureFilePathLabel);
		structureFilePathField = new JTextField();
		structureFilePathField.setToolTipText(LangResources.get("structureFilePath_help"));
		structureFilePathField.setPreferredSize(new Dimension(130, structureFilePathField.getPreferredSize().height));
		structureFilePathField.addKeyListener(new KeyAdapter() {
			@Override
			public void keyReleased(final KeyEvent event) {
				checkButtonStatus();
			}
		});
		structureFilePathPanel.add(structureFilePathField);
		FileDropSupport.install(structureFilePathField, FileDropSupport.Accept.FILES, droppedFile -> checkButtonStatus());

		structureFileButton = createFieldButton(IconKind.FOLDER, LangResources.get("browse"));
		structureFileButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					final File structureFile = selectFile(structureFilePathField.getText(), LangResources.get("structureFilePath"));
					if (structureFile != null) {
						structureFilePathField.setText(structureFile.getAbsolutePath());
					}
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		structureFilePathPanel.add(structureFileButton);

		createCompleteStructureFileButton = createFieldButton(IconKind.PLUS, null);
		createCompleteStructureFileButton.setToolTipText(LangResources.get("createCompleteStructure_help"));
		createCompleteStructureFileButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					if (StringUtilities.isBlank((structureFilePathField.getText()))) {
						final File structureFile = selectFile(structureFilePathField.getText(), LangResources.get("createCompleteStructure"));
						if (structureFile != null) {
							structureFilePathField.setText(structureFile.getAbsolutePath());
						}
					}

					if (StringUtilities.isNotBlank((structureFilePathField.getText()))) {
						if (!new File(structureFilePathField.getText()).exists()) {
							new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + "File does not exist: '" + structureFilePathField.getText() + "'").withDialogStyle(DialogStyle.ERROR).open();
						} else {
							// The worker opens its own connection, an additional one is not needed (and kept e.g. Derby busy)
							try (FileInputStream jsonStructureDataInputStream = new FileInputStream(structureFilePathField.getText())) {
								final DbStructureWorker worker = new DbStructureWorker(
										null,
										getConfigurationAsDefinition(),
										jsonStructureDataInputStream);
								final ProgressDialog<DbStructureWorker> progressDialog = new ProgressDialog<>(dbImportGui, DbImport.APPLICATION_NAME, null, worker);
								worker.setParent(progressDialog);
								final Result result = progressDialog.open();

								if (result == Result.CANCELED) {
									new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME, LangResources.get("error.canceledbyuser")).withDialogStyle(DialogStyle.WARNING).open();
								} else if (result == Result.ERROR) {
									final Exception e = worker.getError();
									if (e instanceof DbImportException) {
										new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
									} else {
										final String stacktrace = ExceptionUtilities.getStackTrace(e);
										new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getClass().getSimpleName() + ":\n" + e.getMessage() + "\n\n" + stacktrace).withDialogStyle(DialogStyle.ERROR).open();
									}
								} else {
									new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " OK", "Structure creation result:\n\t" + worker.getCreatedTables() + " created tables\n\t" + worker.getCreatedColumns() + " added columns").withDialogStyle(DialogStyle.INFORMATION).withBackgroundColor(ModernUi.SUCCESS_LIGHT).open();
								}
							}
						}
					}
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		structureFilePathPanel.add(createCompleteStructureFileButton);
		mandatoryParameterPanel.add(structureFilePathPanel);

		// Schema file panel
		final JPanel schemaFilePathPanel = new JPanel();
		schemaFilePathPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel schemaFilePathLabel = new JLabel(LangResources.get("schemaFilePath"));
		schemaFilePathPanel.add(schemaFilePathLabel);
		schemaFilePathField = new JTextField();
		schemaFilePathField.setToolTipText(LangResources.get("schemaFilePath_help"));
		schemaFilePathField.setPreferredSize(new Dimension(175, schemaFilePathField.getPreferredSize().height));
		schemaFilePathPanel.add(schemaFilePathField);
		FileDropSupport.install(schemaFilePathField, FileDropSupport.Accept.FILES);

		schemaFileButton = createFieldButton(IconKind.FOLDER, LangResources.get("browse"));
		schemaFileButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					final File schemaFile = selectFile(schemaFilePathField.getText(), LangResources.get("schemaFilePath"));
					if (schemaFile != null) {
						schemaFilePathField.setText(schemaFile.getAbsolutePath());
					}
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		schemaFilePathPanel.add(schemaFileButton);
		mandatoryParameterPanel.add(schemaFilePathPanel);

		// Encoding Pane
		final JPanel encodingPanel = new JPanel();
		encodingPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel encodingLabel = new JLabel(LangResources.get("encoding"));
		encodingPanel.add(encodingLabel);
		encodingCombo = new DropDown();
		encodingCombo.setToolTipText(LangResources.get("encoding_help"));
		encodingCombo.setPreferredSize(new Dimension(200, encodingCombo.getPreferredSize().height));
		encodingCombo.addItem(StandardCharsets.UTF_8.name());
		encodingCombo.addItem(StandardCharsets.ISO_8859_1.name());
		encodingCombo.addItem("ISO-8859-15");
		// Editable like the former combo box: presets, but any other value may be typed in
		encodingCombo.setCaseSensitive(false);
		encodingCombo.setMatchMode(DropDown.MatchMode.CONTAINS);
		encodingCombo.setAllowCustomValues(true);
		encodingCombo.setText(StandardCharsets.UTF_8.name());
		encodingPanel.add(encodingCombo);
		mandatoryParameterPanel.add(encodingPanel);

		// Separator Pane
		final JPanel separatorPanel = new JPanel();
		separatorPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel separatorLabel = new JLabel(LangResources.get("separator"));
		separatorPanel.add(separatorLabel);
		separatorCombo = new DropDown();
		separatorCombo.setToolTipText(LangResources.get("separator_help"));
		separatorCombo.setPreferredSize(new Dimension(200, separatorCombo.getPreferredSize().height));
		separatorCombo.addItem(";");
		separatorCombo.addItem(",");
		// Editable like the former combo box: presets, but any other value may be typed in
		separatorCombo.setAllowCustomValues(true);
		separatorCombo.setText(";");
		separatorPanel.add(separatorCombo);
		mandatoryParameterPanel.add(separatorPanel);

		// StringQuote Pane
		final JPanel stringQuotePanel = new JPanel();
		stringQuotePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel stringQuoteLabel = new JLabel(LangResources.get("stringquote"));
		stringQuotePanel.add(stringQuoteLabel);
		stringQuoteCombo = new DropDown();
		stringQuoteCombo.setToolTipText(LangResources.get("stringquote_help"));
		stringQuoteCombo.setPreferredSize(new Dimension(200, stringQuoteCombo.getPreferredSize().height));
		stringQuoteCombo.addItem("\"");
		stringQuoteCombo.addItem("'");
		// Editable like the former combo box: presets, but any other value may be typed in
		stringQuoteCombo.setAllowCustomValues(true);
		stringQuoteCombo.setText("\"");
		stringQuotePanel.add(stringQuoteCombo);
		mandatoryParameterPanel.add(stringQuotePanel);

		// escapeStringQuote Pane
		final JPanel escapeStringQuotePanel = new JPanel();
		escapeStringQuotePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel escapeStringQuoteLabel = new JLabel(LangResources.get("escapestringquote"));
		escapeStringQuotePanel.add(escapeStringQuoteLabel);
		escapeStringQuoteCombo = new DropDown();
		escapeStringQuoteCombo.setToolTipText(LangResources.get("escapestringquote_help"));
		escapeStringQuoteCombo.setPreferredSize(new Dimension(200, escapeStringQuoteCombo.getPreferredSize().height));
		escapeStringQuoteCombo.addItem("\"");
		escapeStringQuoteCombo.addItem("'");
		escapeStringQuoteCombo.addItem("\\");
		// Editable like the former combo box: presets, but any other value may be typed in
		escapeStringQuoteCombo.setAllowCustomValues(true);
		escapeStringQuoteCombo.setText("\"");
		escapeStringQuotePanel.add(escapeStringQuoteCombo);
		mandatoryParameterPanel.add(escapeStringQuotePanel);

		// NullValueString Pane
		final JPanel nullValueStringPanel = new JPanel();
		nullValueStringPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel nullValueStringLabel = new JLabel(LangResources.get("nullvaluetext"));
		nullValueStringPanel.add(nullValueStringLabel);
		nullValueStringCombo = new DropDown();
		nullValueStringCombo.setToolTipText(LangResources.get("nullvaluetext_help"));
		nullValueStringCombo.setPreferredSize(new Dimension(200, nullValueStringCombo.getPreferredSize().height));
		nullValueStringCombo.addItem("");
		nullValueStringCombo.addItem("NULL");
		nullValueStringCombo.addItem("Null");
		nullValueStringCombo.addItem("null");
		nullValueStringCombo.addItem("<null>");
		// Editable like the former combo box: presets, but any other value may be typed in
		// Case-sensitive, because "NULL", "Null" and "null" are different values here
		nullValueStringCombo.setCaseSensitive(true);
		nullValueStringCombo.setMatchMode(DropDown.MatchMode.STARTS_WITH);
		nullValueStringCombo.setAllowCustomValues(true);
		nullValueStringCombo.setText("");
		nullValueStringPanel.add(nullValueStringCombo);
		mandatoryParameterPanel.add(nullValueStringPanel);

		// Importmode Panel
		final JPanel importModePanel = new JPanel();
		importModePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel importModeLabel = new JLabel(LangResources.get("importMode"));
		importModePanel.add(importModeLabel);
		importModeCombo = new DropDown();
		importModeCombo.setToolTipText(LangResources.get("importMode_help"));
		importModeCombo.setPreferredSize(new Dimension(200, importModeCombo.getPreferredSize().height));
		// Fixed list: no custom values (like the former non-editable combo box)
		importModeCombo.setCaseSensitive(false);
		importModeCombo.setMatchMode(DropDown.MatchMode.CONTAINS);
		importModeCombo.setAllowCustomValues(false);
		importModeCombo.addItem("CLEARINSERT");
		importModeCombo.addItem("INSERT");
		importModeCombo.addItem("UPDATE");
		importModeCombo.addItem("UPSERT");
		importModeCombo.setText(importModeCombo.getItems()[0]);
		importModeCombo.addActionListener(event -> checkButtonStatus());
		importModePanel.add(importModeCombo);
		mandatoryParameterPanel.add(importModePanel);

		// Duplicatemode Panel
		final JPanel duplicateModePanel = new JPanel();
		duplicateModePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel duplicateModeLabel = new JLabel(LangResources.get("duplicateMode"));
		duplicateModePanel.add(duplicateModeLabel);
		duplicateModeCombo = new DropDown();
		duplicateModeCombo.setToolTipText(LangResources.get("duplicateMode_help"));
		duplicateModeCombo.setPreferredSize(new Dimension(200, duplicateModeCombo.getPreferredSize().height));
		// Fixed list: no custom values (like the former non-editable combo box)
		duplicateModeCombo.setCaseSensitive(false);
		duplicateModeCombo.setMatchMode(DropDown.MatchMode.CONTAINS);
		duplicateModeCombo.setAllowCustomValues(false);
		for (final DuplicateMode duplicateMode : DuplicateMode.values()) {
			duplicateModeCombo.addItem(duplicateMode.toString());
		}
		duplicateModeCombo.setText(duplicateModeCombo.getItems()[0]);
		duplicateModeCombo.addActionListener(event -> checkButtonStatus());
		duplicateModePanel.add(duplicateModeCombo);
		mandatoryParameterPanel.add(duplicateModePanel);

		// Key columns Panel
		final JPanel keyColumnsPanel = new JPanel();
		keyColumnsPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel keycolumnsLabel = new JLabel(LangResources.get("keyColumns"));
		keyColumnsPanel.add(keycolumnsLabel);
		keyColumnsField = new JTextField();
		keyColumnsField.setToolTipText(LangResources.get("keyColumns_help"));
		keyColumnsField.setPreferredSize(new Dimension(200, keyColumnsField.getPreferredSize().height));
		keyColumnsPanel.add(keyColumnsField);
		mandatoryParameterPanel.add(keyColumnsPanel);

		// Mapping Panel
		final JPanel mappingPanel = new JPanel();
		mappingPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel mappingLabel = new JLabel(LangResources.get("mapping"));
		mappingPanel.add(mappingLabel);
		mappingField = new JTextArea();
		mappingField.setToolTipText(LangResources.get("mapping_help"));
		final JScrollPane mappingScrollpane = new JScrollPane(mappingField);
		mappingScrollpane.setPreferredSize(new Dimension(200, 75));
		mappingPanel.add(mappingScrollpane);
		mandatoryParameterPanel.add(mappingPanel);

		// Additional Insert values Panel
		final JPanel additionalInsertValuesPanel = new JPanel();
		additionalInsertValuesPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel additionalInsertValuesLabel = new JLabel(LangResources.get("additionalInsertValues"));
		additionalInsertValuesPanel.add(additionalInsertValuesLabel);
		additionalInsertValuesField = new JTextArea();
		additionalInsertValuesField.setToolTipText(LangResources.get("additionalInsertValues_help"));
		final JScrollPane additionalInsertValuesScrollpane = new JScrollPane(additionalInsertValuesField);
		additionalInsertValuesScrollpane.setPreferredSize(new Dimension(200, 35));
		additionalInsertValuesPanel.add(additionalInsertValuesScrollpane);
		mandatoryParameterPanel.add(additionalInsertValuesPanel);

		// Additional Update values Panel
		final JPanel additionalUpdateValuesPanel = new JPanel();
		additionalUpdateValuesPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel additionalUpdateValuesLabel = new JLabel(LangResources.get("additionalUpdateValues"));
		additionalUpdateValuesPanel.add(additionalUpdateValuesLabel);
		additionalUpdateValuesField = new JTextArea();
		additionalUpdateValuesField.setToolTipText(LangResources.get("additionalUpdateValues_help"));
		final JScrollPane additionalUpdateValuesScrollpane = new JScrollPane(additionalUpdateValuesField);
		additionalUpdateValuesScrollpane.setPreferredSize(new Dimension(200, 35));
		additionalUpdateValuesPanel.add(additionalUpdateValuesScrollpane);
		mandatoryParameterPanel.add(additionalUpdateValuesPanel);

		// Database timezone Panel
		final JPanel databaseTimezonePanel = new JPanel();
		databaseTimezonePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel databaseTimezoneLabel = new JLabel(LangResources.get("databaseTimezone"));
		databaseTimezonePanel.add(databaseTimezoneLabel);
		databaseTimezoneCombo = new DropDown();
		databaseTimezoneCombo.setToolTipText(LangResources.get("databaseTimezone_help"));
		databaseTimezoneCombo.setPreferredSize(new Dimension(200, databaseTimezoneCombo.getPreferredSize().height));
		// Fixed list: no custom values (like the former non-editable combo box)
		databaseTimezoneCombo.setCaseSensitive(false);
		databaseTimezoneCombo.setMatchMode(DropDown.MatchMode.CONTAINS);
		databaseTimezoneCombo.setAllowCustomValues(false);
		for (final String databaseTimezone : TimeZone.getAvailableIDs()) {
			databaseTimezoneCombo.addItem(databaseTimezone);
		}
		databaseTimezoneCombo.setText(TimeZone.getDefault().getID());
		databaseTimezoneCombo.addActionListener(event -> checkButtonStatus());
		databaseTimezonePanel.add(databaseTimezoneCombo);
		mandatoryParameterPanel.add(databaseTimezonePanel);

		// Import data timezone Panel
		final JPanel importDataTimezonePanel = new JPanel();
		importDataTimezonePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel importDataTimezoneLabel = new JLabel(LangResources.get("importDataTimezone"));
		importDataTimezonePanel.add(importDataTimezoneLabel);
		importDataTimezoneCombo = new DropDown();
		importDataTimezoneCombo.setToolTipText(LangResources.get("importDataTimezone_help"));
		importDataTimezoneCombo.setPreferredSize(new Dimension(200, importDataTimezoneCombo.getPreferredSize().height));
		// Fixed list: no custom values (like the former non-editable combo box)
		importDataTimezoneCombo.setCaseSensitive(false);
		importDataTimezoneCombo.setMatchMode(DropDown.MatchMode.CONTAINS);
		importDataTimezoneCombo.setAllowCustomValues(false);
		for (final String importDataTimezone : TimeZone.getAvailableIDs()) {
			importDataTimezoneCombo.addItem(importDataTimezone);
		}
		importDataTimezoneCombo.setText(TimeZone.getDefault().getID());
		importDataTimezoneCombo.addActionListener(event -> checkButtonStatus());
		importDataTimezonePanel.add(importDataTimezoneCombo);
		mandatoryParameterPanel.add(importDataTimezonePanel);

		// Import date format
		final JPanel importDateFormatPanel = new JPanel();
		importDateFormatPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel importDateFormatLabel = new JLabel(LangResources.get("importDateFormat"));
		importDateFormatPanel.add(importDateFormatLabel);
		importDateFormatField = new JTextField();
		importDateFormatField.setToolTipText(LangResources.get("importDateFormat_help"));
		importDateFormatField.setPreferredSize(new Dimension(200, importDateFormatField.getPreferredSize().height));
		importDateFormatPanel.add(importDateFormatField);
		mandatoryParameterPanel.add(importDateFormatPanel);

		// Import datetime format
		final JPanel importDateTimeFormatPanel = new JPanel();
		importDateTimeFormatPanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel importDateTimeFormatLabel = new JLabel(LangResources.get("importDateTimeFormat"));
		importDateTimeFormatPanel.add(importDateTimeFormatLabel);
		importDateTimeFormatField = new JTextField();
		importDateTimeFormatField.setToolTipText(LangResources.get("importDateTimeFormat_help"));
		importDateTimeFormatField.setPreferredSize(new Dimension(200, importDateTimeFormatField.getPreferredSize().height));
		importDateTimeFormatPanel.add(importDateTimeFormatField);
		mandatoryParameterPanel.add(importDateTimeFormatPanel);

		// BlockSize format
		final JPanel blockSizePanel = new JPanel();
		blockSizePanel.setLayout(new FlowLayout(FlowLayout.RIGHT));
		final JLabel blockSizeLabel = new JLabel(LangResources.get("batchBlockSize"));
		blockSizePanel.add(blockSizeLabel);
		batchBlockSizeField = new JTextField();
		batchBlockSizeField.setText("1000");
		batchBlockSizeField.setToolTipText(LangResources.get("batchBlockSize_help"));
		batchBlockSizeField.setPreferredSize(new Dimension(200, batchBlockSizeField.getPreferredSize().height));
		blockSizePanel.add(batchBlockSizeField);
		mandatoryParameterPanel.add(blockSizePanel);

		// Optional parameters Panel
		final JPanel optionalParametersPanel = new JPanel();
		optionalParametersPanel.setLayout(new BoxLayout(optionalParametersPanel, BoxLayout.PAGE_AXIS));

		inlineDataBox = new JCheckBox(LangResources.get("inlineData"));
		inlineDataBox.setToolTipText(LangResources.get("inlineData_help"));
		optionalParametersPanel.add(inlineDataBox);

		fileLogBox = new JCheckBox(LangResources.get("filelog"));
		fileLogBox.setToolTipText(LangResources.get("filelog_help"));
		optionalParametersPanel.add(fileLogBox);

		allowUnderfilledLinesBox = new JCheckBox(LangResources.get("allowUnderfilledLines"));
		allowUnderfilledLinesBox.setToolTipText(LangResources.get("allowUnderfilledLines_help"));
		optionalParametersPanel.add(allowUnderfilledLinesBox);

		removeSurplusEmptyTrailingColumnsBox = new JCheckBox(LangResources.get("removeSurplusEmptyTrailingColumns"));
		removeSurplusEmptyTrailingColumnsBox.setToolTipText(LangResources.get("removeSurplusEmptyTrailingColumns_help"));
		optionalParametersPanel.add(removeSurplusEmptyTrailingColumnsBox);

		interpretEscapeSequencesBox = new JCheckBox(LangResources.get("interpretEscapeSequences"));
		interpretEscapeSequencesBox.setToolTipText(LangResources.get("interpretEscapeSequences_help"));
		interpretEscapeSequencesBox.setSelected(true);
		optionalParametersPanel.add(interpretEscapeSequencesBox);

		noHeadersBox = new JCheckBox(LangResources.get("noheaders"));
		noHeadersBox.setToolTipText(LangResources.get("noheaders_help"));
		optionalParametersPanel.add(noHeadersBox);

		createTableBox = new JCheckBox(LangResources.get("createTable"));
		createTableBox.setToolTipText(LangResources.get("createTable_help"));
		optionalParametersPanel.add(createTableBox);

		onlyCommitOnFullSuccessBox = new JCheckBox(LangResources.get("onlyCommitOnFullSuccess"));
		onlyCommitOnFullSuccessBox.setToolTipText(LangResources.get("onlyCommitOnFullSuccess_help"));
		optionalParametersPanel.add(onlyCommitOnFullSuccessBox);

		createNewIndexIfNeededBox = new JCheckBox(LangResources.get("createNewIndexIfNeeded"));
		createNewIndexIfNeededBox.setToolTipText(LangResources.get("createNewIndexIfNeeded_help"));
		optionalParametersPanel.add(createNewIndexIfNeededBox);

		deactivateForeignKeyConstraintsBox = new JCheckBox(LangResources.get("deactivateForeignKeyConstraints"));
		deactivateForeignKeyConstraintsBox.setToolTipText(LangResources.get("deactivateForeignKeyConstraints_help"));
		optionalParametersPanel.add(deactivateForeignKeyConstraintsBox);

		deactivateTriggersBox = new JCheckBox(LangResources.get("deactivateTriggers"));
		deactivateTriggersBox.setToolTipText(LangResources.get("deactivateTriggers_help"));
		optionalParametersPanel.add(deactivateTriggersBox);

		updateWithNullDataBox = new JCheckBox(LangResources.get("updateWithNullData"));
		updateWithNullDataBox.setToolTipText(LangResources.get("updateWithNullData_help"));
		optionalParametersPanel.add(updateWithNullDataBox);

		trimDataBox = new JCheckBox(LangResources.get("trimData"));
		trimDataBox.setToolTipText(LangResources.get("trimData_help"));
		optionalParametersPanel.add(trimDataBox);

		logErroneousDataBox = new JCheckBox(LangResources.get("logErroneousData"));
		logErroneousDataBox.setToolTipText(LangResources.get("logErroneousData_help"));
		optionalParametersPanel.add(logErroneousDataBox);

		noSingleModeBox = new JCheckBox(LangResources.get("preventBatchFallbackToSingleLineOnErrors"));
		noSingleModeBox.setToolTipText(LangResources.get("preventBatchFallbackToSingleLineOnErrors_help"));
		optionalParametersPanel.add(noSingleModeBox);

		// Button Pane
		final JPanel buttonPanel = new JPanel();
		buttonPanel.setLayout(new BoxLayout(buttonPanel, BoxLayout.LINE_AXIS));

		// Start Button
		final Button startButton = new Button(LangResources.get("import"), IconKind.PLAY, ButtonStyle.PRIMARY);
		startButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					importData(getConfigurationAsDefinition(), dbImportGui);
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		buttonPanel.add(startButton);

		buttonPanel.add(Box.createRigidArea(new Dimension(5, 0)));

		// Mapping Button
		mappingButton = new Button(LangResources.get("createMapping"), IconKind.EDIT, ButtonStyle.SECONDARY);
		mappingButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					createMapping(getConfigurationAsDefinition(), dbImportGui);
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		buttonPanel.add(mappingButton);

		buttonPanel.add(Box.createRigidArea(new Dimension(5, 0)));

		// Migration Button
		final Button migrationButton = new Button(LangResources.get("migration"), IconKind.FILE, ButtonStyle.SECONDARY);
		migrationButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				showMigrationDialog();
			}
		});
		buttonPanel.add(migrationButton);

		buttonPanel.add(Box.createRigidArea(new Dimension(5, 0)));

		// Blob upload Button
		final Button blobUploadButton = new Button(LangResources.get("blobUpload"), IconKind.FILE, ButtonStyle.SECONDARY);
		blobUploadButton.setToolTipText(LangResources.get("blobUpload_help"));
		blobUploadButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					new BlobUploadDialog(dbImportGui, getConfigurationAsDefinition()).setVisible(true);
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		buttonPanel.add(blobUploadButton);

		buttonPanel.add(Box.createRigidArea(new Dimension(5, 0)));

		// Preferences Button
		final Button preferencesButton = createHeaderButton(IconKind.LOCK, LangResources.get("preferences"));
		preferencesButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					final SecurePreferencesDialog credentialsDialog = new SecurePreferencesDialog(dbImportGui, DbImport.APPLICATION_NAME + " " + LangResources.get("preferences"),
						LangResources.get("preferences_text"), DbImport.SECURE_PREFERENCES_FILE, LangResources.get("load"), LangResources.get("create"), LangResources.get("update"),
						LangResources.get("delete"), LangResources.get("preferences_save"), LangResources.get("preferences_saveWithNewPassword"), LangResources.get("cancel"),
						LangResources.get("preferences_password_text"), LangResources.get("password"), LangResources.get("ok"), LangResources.get("cancel"));

					credentialsDialog.setCurrentDataEntry(getConfigurationAsDefinition());
					credentialsDialog.setPassword(temporaryPreferencesPassword);
					credentialsDialog.open();
					if (credentialsDialog.getCurrentDataEntry() != null) {
						setConfigurationByDefinition((DbImportDefinition) credentialsDialog.getCurrentDataEntry());
					}

					temporaryPreferencesPassword = credentialsDialog.getPassword();
				} catch (final Exception e) {
					temporaryPreferencesPassword = null;
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		buttonPanel.add(preferencesButton);

		buttonPanel.add(Box.createRigidArea(new Dimension(5, 0)));

		// Configuration Button
		final Button configurationButton = createHeaderButton(IconKind.GEAR, LangResources.get("configuration"));
		configurationButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				try {
					byte[] iconData;
					try (InputStream inputStream = getClass().getClassLoader().getResourceAsStream("DbImport.ico")) {
						iconData = IoUtilities.toByteArray(inputStream);
					}

					Image iconImage;
					try (InputStream imageIconStream = getClass().getClassLoader().getResourceAsStream("DbImport_Icon.png")) {
						iconImage = ImageIO.read(getClass().getClassLoader().getResource("DbImport_Icon.png"));
					}

					final List<String> appParameters = new ArrayList<>();
					appParameters.add("gui");
					final ApplicationConfigurationDialog applicationConfigurationDialog = new ApplicationConfigurationDialog(dbImportGui, DbImport.APPLICATION_NAME, DbImport.APPLICATION_STARTUPCLASS_NAME, DbImport.VERSION, DbImport.VERSION_BUILDTIME, applicationConfiguration, iconData, iconImage, DbImport.VERSIONINFO_DOWNLOAD_URL, DbImport.TRUSTED_UPDATE_CA_CERTIFICATES, appParameters, false);
					final Result result = applicationConfigurationDialog.open();
					if (result == Result.OK) {
						applicationConfiguration.save();
					}
				} catch (final Exception e) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				}
			}
		});
		buttonPanel.add(configurationButton);

		buttonPanel.add(Box.createRigidArea(new Dimension(5, 0)));

		// Close Button
		final Button closeButton = new Button(LangResources.get("close"), null, ButtonStyle.SECONDARY);
		closeButton.addActionListener(new ActionListener() {
			@Override
			public void actionPerformed(final ActionEvent event) {
				dispose();
				System.exit(0);
			}
		});
		buttonPanel.add(closeButton);

		// Sections of the parameter form, each starting at the given row
		final Map<JPanel, String> sectionStarts = new HashMap<>();
		sectionStarts.put(dbTypePanel, LangResources.get("section_database"));
		sectionStarts.put(tableNamePanel, LangResources.get("section_importData"));
		sectionStarts.put(importModePanel, LangResources.get("section_importBehaviour"));
		sectionStarts.put(databaseTimezonePanel, LangResources.get("section_formats"));
		final JPanel formPanel = createFormPanel(mandatoryParameterPanel, sectionStarts);

		final JScrollPane formScrollPane = new JScrollPane(formPanel);
		formScrollPane.setBorder(BorderFactory.createEmptyBorder());
		formScrollPane.getViewport().setBackground(ModernUi.CARD);
		ModernUi.styleScrollBars(formScrollPane, ModernUi.CARD);
		formScrollPane.setPreferredSize(new Dimension(formPanel.getPreferredSize().width + 16, 470));
		final Card formCard = new Card(null, null, 10);
		formCard.setContent(formScrollPane);

		optionalParametersPanel.setOpaque(false);
		ModernUi.blendIntoCard(optionalParametersPanel);
		final Card optionsCard = new Card(LangResources.get("section_options"), IconKind.CHECK, 10);
		final JPanel optionsContent = new JPanel(new BorderLayout());
		optionsContent.setOpaque(false);
		optionsContent.add(optionalParametersPanel, BorderLayout.NORTH);
		optionsCard.setContent(optionsContent);

		final JPanel cardsPanel = new JPanel(new GridBagLayout());
		cardsPanel.setOpaque(false);
		final GridBagConstraints cardConstraints = new GridBagConstraints();
		cardConstraints.fill = GridBagConstraints.BOTH;
		cardConstraints.weighty = 1;
		cardConstraints.weightx = 1;
		cardsPanel.add(formCard, cardConstraints);
		cardConstraints.weightx = 0;
		cardsPanel.add(optionsCard, cardConstraints);

		// Action bar: secondary tools on the left, the main action and close (rightmost) on the right
		final JPanel leftActions = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 0));
		leftActions.setOpaque(false);
		leftActions.add(mappingButton);
		leftActions.add(migrationButton);
		leftActions.add(blobUploadButton);
		final JPanel rightActions = new JPanel(new FlowLayout(FlowLayout.RIGHT, 8, 0));
		rightActions.setOpaque(false);
		rightActions.add(startButton);
		rightActions.add(closeButton);
		final JPanel actionContent = new JPanel(new BorderLayout());
		actionContent.setOpaque(false);
		actionContent.add(leftActions, BorderLayout.WEST);
		actionContent.add(rightActions, BorderLayout.EAST);
		final Card actionCard = new Card(null, null, 6);
		actionCard.setContent(actionContent);

		final JPanel mainPanel = new JPanel(new BorderLayout(0, 2));
		mainPanel.setBackground(ModernUi.BACKGROUND);
		mainPanel.setBorder(BorderFactory.createEmptyBorder(8, 8, 6, 8));
		mainPanel.add(cardsPanel, BorderLayout.CENTER);
		mainPanel.add(actionCard, BorderLayout.SOUTH);

		final JPanel contentPane = new JPanel(new BorderLayout());
		contentPane.setBackground(ModernUi.BACKGROUND);
		contentPane.add(createHeader(preferencesButton, configurationButton), BorderLayout.NORTH);
		contentPane.add(mainPanel, BorderLayout.CENTER);
		setContentPane(contentPane);

		setConfigurationByDefinition(dbImportDefinition);

		checkButtonStatus();

		pack();
		setMinimumSize(new Dimension(Math.min(getWidth(), 760), 480));

		setLocationRelativeTo(null);
	}

	/**
	 * Gradient header with logo, application name, version and the buttons for the preferences and the configuration.
	 */
	private JPanel createHeader(final Button preferencesButton, final Button configurationButton) {
		final GradientHeader header = new GradientHeader();
		final java.net.URL iconUrl = getClass().getClassLoader().getResource("DbImport_Icon.png");
		header.add(ModernUi.createLogo(iconUrl == null ? null : new ImageIcon(iconUrl)), BorderLayout.WEST);

		final JLabel applicationLabel = new JLabel(DbImport.APPLICATION_NAME);
		applicationLabel.setForeground(Color.WHITE);
		applicationLabel.setFont(ModernUi.baseFont().deriveFont(Font.BOLD, 21f));
		final JLabel versionLabel = new JLabel("Version " + DbImport.VERSION);
		versionLabel.setForeground(new Color(255, 255, 255, 190));
		final JPanel titlePanel = new JPanel(new GridLayout(2, 1, 0, 0));
		titlePanel.setOpaque(false);
		titlePanel.add(applicationLabel);
		titlePanel.add(versionLabel);
		header.add(titlePanel, BorderLayout.CENTER);

		final JPanel applicationButtonPanel = new JPanel(new FlowLayout(FlowLayout.RIGHT, 4, 0));
		applicationButtonPanel.setOpaque(false);
		applicationButtonPanel.add(preferencesButton);
		applicationButtonPanel.add(configurationButton);
		// GridBagLayout centers the buttons vertically in the header
		final JPanel eastPanel = new JPanel(new GridBagLayout());
		eastPanel.setOpaque(false);
		eastPanel.add(applicationButtonPanel);
		header.add(eastPanel, BorderLayout.EAST);
		return header;
	}

	/**
	 * Transparent icon button for the gradient header; the text is shown as tooltip.
	 */
	private static Button createHeaderButton(final IconKind iconKind, final String text) {
		final Button button = new Button(null, iconKind, ButtonStyle.HEADER);
		button.setToolTipText(text);
		button.getAccessibleContext().setAccessibleName(text);
		return button;
	}

	/**
	 * Small square button next to an input field, e.g. to browse for a file.
	 */
	private static Button createFieldButton(final IconKind iconKind, final String toolTipText) {
		final Button button = new Button(null, iconKind, ButtonStyle.SECONDARY);
		button.setPreferredSize(new Dimension(FIELD_BUTTON_SIZE, FIELD_BUTTON_SIZE));
		if (toolTipText != null) {
			button.setToolTipText(toolTipText);
			button.getAccessibleContext().setAccessibleName(toolTipText);
		}
		return button;
	}

	/**
	 * Rebuilds the parameter rows (each a panel with a label, an input component and optional buttons) as one
	 * aligned form with a label column, an input column and a button column, divided into sections.
	 *
	 * @param rowContainer panel holding the row panels
	 * @param sectionStarts section titles by the row panel that starts the section
	 * @return the form panel
	 */
	private static JPanel createFormPanel(final JPanel rowContainer, final Map<JPanel, String> sectionStarts) {
		final JPanel formPanel = new JPanel(new GridBagLayout());
		formPanel.setBackground(ModernUi.CARD);
		formPanel.setBorder(BorderFactory.createEmptyBorder(0, 2, 0, 8));

		int row = 0;
		for (final Component rowComponent : rowContainer.getComponents()) {
			if (!(rowComponent instanceof final JPanel rowPanel)) {
				continue;
			}

			final String sectionTitle = sectionStarts.get(rowPanel);
			if (sectionTitle != null) {
				final JLabel sectionLabel = ModernUi.createSectionTitle(sectionTitle);
				if (row > 0) {
					sectionLabel.setBorder(BorderFactory.createCompoundBorder(
							BorderFactory.createMatteBorder(1, 0, 0, 0, ModernUi.INNER_BORDER),
							BorderFactory.createEmptyBorder(10, 0, 2, 0)));
				} else {
					sectionLabel.setBorder(BorderFactory.createEmptyBorder(0, 0, 2, 0));
				}
				final GridBagConstraints sectionConstraints = new GridBagConstraints();
				sectionConstraints.gridx = 0;
				sectionConstraints.gridy = row++;
				sectionConstraints.gridwidth = 3;
				sectionConstraints.fill = GridBagConstraints.HORIZONTAL;
				sectionConstraints.insets = new Insets(row > 1 ? 8 : 0, 0, 4, 0);
				formPanel.add(sectionLabel, sectionConstraints);
			}

			// Copy first: adding a component to the form removes it from the row panel
			final Component[] parts = rowPanel.getComponents();
			if (parts.length < 2) {
				continue;
			}
			final Component field = parts[1];
			final boolean multiLine = field instanceof JScrollPane;
			styleFormField(field);

			if (parts[0] instanceof final JLabel label) {
				label.setForeground(ModernUi.MUTED);
				final GridBagConstraints labelConstraints = new GridBagConstraints();
				labelConstraints.gridx = 0;
				labelConstraints.gridy = row;
				labelConstraints.anchor = multiLine ? GridBagConstraints.NORTHWEST : GridBagConstraints.WEST;
				labelConstraints.insets = new Insets(multiLine ? 9 : 3, 0, 3, 12);
				formPanel.add(label, labelConstraints);
			}

			final boolean hasButtons = parts.length > 2;
			final GridBagConstraints fieldConstraints = new GridBagConstraints();
			fieldConstraints.gridx = 1;
			fieldConstraints.gridy = row;
			fieldConstraints.gridwidth = hasButtons ? 1 : 2;
			fieldConstraints.weightx = 1;
			fieldConstraints.fill = field instanceof JCheckBox ? GridBagConstraints.NONE : GridBagConstraints.HORIZONTAL;
			fieldConstraints.anchor = GridBagConstraints.WEST;
			fieldConstraints.insets = new Insets(3, 0, 3, 0);
			formPanel.add(field, fieldConstraints);

			if (hasButtons) {
				final JPanel buttonsPanel = new JPanel(new FlowLayout(FlowLayout.LEFT, 0, 0));
				buttonsPanel.setOpaque(false);
				for (int i = 2; i < parts.length; i++) {
					if (i > 2) {
						buttonsPanel.add(Box.createRigidArea(new Dimension(4, 0)));
					}
					buttonsPanel.add(parts[i]);
				}
				final GridBagConstraints buttonConstraints = new GridBagConstraints();
				buttonConstraints.gridx = 2;
				buttonConstraints.gridy = row;
				buttonConstraints.anchor = multiLine ? GridBagConstraints.NORTHWEST : GridBagConstraints.WEST;
				buttonConstraints.insets = new Insets(3, 6, 3, 0);
				formPanel.add(buttonsPanel, buttonConstraints);
			}

			row++;
		}

		// Keeps the rows at the top
		final GridBagConstraints fillerConstraints = new GridBagConstraints();
		fillerConstraints.gridy = row;
		fillerConstraints.weighty = 1;
		formPanel.add(Box.createGlue(), fillerConstraints);

		return formPanel;
	}

	/**
	 * Applies the modern style and the common width to an input component of the form.
	 */
	private static void styleFormField(final Component field) {
		if (field instanceof final JScrollPane scrollPane && scrollPane.getViewport().getView() instanceof final JTextArea textArea) {
			final int height = Math.max(MIN_TEXT_AREA_HEIGHT, scrollPane.getPreferredSize().height);
			ModernUi.styleTextArea(textArea, scrollPane, false);
			scrollPane.setPreferredSize(new Dimension(FIELD_WIDTH, height));
			scrollPane.setMinimumSize(new Dimension(FIELD_WIDTH / 2, height));
		} else if (field instanceof final JTextField textField) {
			ModernUi.styleTextField(textField, false);
			textField.setPreferredSize(null);
			textField.setPreferredSize(new Dimension(FIELD_WIDTH, textField.getPreferredSize().height));
			textField.setMinimumSize(new Dimension(FIELD_WIDTH / 2, textField.getPreferredSize().height));
		} else if (field instanceof final DropDown dropDown) {
			dropDown.setPreferredSize(null);
			dropDown.setPreferredSize(new Dimension(FIELD_WIDTH, dropDown.getPreferredSize().height));
		} else if (field instanceof final JCheckBox checkBox) {
			checkBox.setOpaque(false);
		}
	}

	private void showMigrationDialog() {
		new SqlDdlMigrationDialog(this).setVisible(true);
	}

	/**
	 * Reads the columns of the destination table and the properties of the import data and shows the mapping
	 * dialog to edit the mapping.
	 *
	 * @param configurationAsDefinition the current import configuration
	 * @param dbImportGui the GUI, used as parent of the mapping dialog
	 * @throws Exception if the import file or table name is missing, or the data or table cannot be read
	 */
	protected void createMapping(final DbImportDefinition configurationAsDefinition, final DbImportGui dbImportGui) throws Exception {
		if (StringUtilities.isBlank(importFilePathOrDataField.getText())) {
			throw new DbImportException("ImportFilePath is needed for mapping");
		} else if (StringUtilities.isBlank(tableNameField.getText())) {
			throw new DbImportException("TableName is needed for mapping");
		}

		try (Connection connection = DbUtilities.createConnection(configurationAsDefinition, true)) {
			CaseInsensitiveMap<DbColumnType> columnTypes = null;
			if (DbUtilities.checkTableExist(connection, configurationAsDefinition.getTableName())) {
				columnTypes = DbUtilities.getColumnDataTypes(connection, configurationAsDefinition.getTableName());
				final List<String> keyColumns = new ArrayList<>(DbUtilities.getPrimaryKeyColumns(connection, configurationAsDefinition.getTableName()));
				Collections.sort(keyColumns);
				if (StringUtilities.isBlank(keyColumnsField.getText())) {
					keyColumnsField.setText(StringUtilities.join(keyColumns, ", "));
				}
			} else if (!configurationAsDefinition.isCreateTable()) {
				throw new DbImportException("Destination table does not exist: " + configurationAsDefinition.getTableName());
			}

			if (!configurationAsDefinition.isInlineData()) {
				if (configurationAsDefinition.getImportFilePathOrData().contains("?") || configurationAsDefinition.getImportFilePathOrData().contains("*")) {
					throw new DbImportException("ImportFilePath may not contain wildcards for create mapping: " + configurationAsDefinition.getImportFilePathOrData());
				}
			}

			final DbImportWorker worker = configurationAsDefinition.getConfiguredWorker(null, true, configurationAsDefinition.getTableName(), configurationAsDefinition.getImportFilePathOrData());
			final ProgressDialog<DbImportWorker> progressDialog = new ProgressDialog<>(this, DbImport.APPLICATION_NAME, null, worker);
			final Result result = progressDialog.open();

			if (result == Result.CANCELED) {
				new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME, LangResources.get("error.canceledbyuser")).withDialogStyle(DialogStyle.WARNING).open();
			} else if (result == Result.ERROR) {
				final Exception e = worker.getError();
				if (e instanceof DbImportException) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				} else {
					final String stacktrace = ExceptionUtilities.getStackTrace(e);
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getClass().getSimpleName() + ":\n" + e.getMessage() + "\n\n" + stacktrace).withDialogStyle(DialogStyle.ERROR).open();
				}
			} else {
				final List<String> dataColumns = worker.getDataPropertyNames();
				if (columnTypes != null) {
					final DbImportMappingDialog columnMappingDialog = new DbImportMappingDialog(this, DbImport.APPLICATION_NAME + " " + LangResources.get("mapping"), columnTypes, dataColumns, configurationAsDefinition.getKeycolumns());
					columnMappingDialog.setMappingString(mappingField.getText());
					columnMappingDialog.open();
					mappingField.setText(columnMappingDialog.getMappingString());
				} else {
					String mappingString = "";
					for (final String dataColumn : dataColumns) {
						if (mappingString.length() > 0) {
							mappingString += "\n";
						}
						mappingString += dataColumn.toLowerCase() + "=\"" + dataColumn + "\"";
					}
					mappingField.setText(mappingString);
				}
			}
		}
	}

	/**
	 * Gets the configuration as definition.
	 *
	 * @return the configuration as definition
	 * @throws Exception
	 *             the exception
	 */
	private DbImportDefinition getConfigurationAsDefinition() throws Exception {
		final DbImportDefinition dbImportDefinition = new DbImportDefinition();

		dbImportDefinition.setDbVendor(DbVendor.getDbVendorByName(getRequiredSelectedItem(dbTypeCombo, "dbtype")));
		dbImportDefinition.setHostnameAndPort(hostField.isEnabled() ? hostField.getText() : null);
		dbImportDefinition.setDbName(dbNameField.getText());
		dbImportDefinition.setUsername(userField.isEnabled() ? userField.getText() : null);
		dbImportDefinition.setPassword(passwordField.isEnabled() ? passwordField.getPassword() : null);
		dbImportDefinition.setSecureConnection(secureConnectionBox.isEnabled() && secureConnectionBox.isSelected());
		dbImportDefinition.setTrustStoreFile(trustStoreFilePathField.isEnabled() && StringUtilities.isNotBlank(trustStoreFilePathField.getText()) ? new File(trustStoreFilePathField.getText()) : null);
		// Was missing, so a password protected TrustStore could not be used from the GUI
		dbImportDefinition.setTrustStorePassword(trustStorePasswordField.isEnabled() && trustStorePasswordField.getPassword().length > 0 ? trustStorePasswordField.getPassword() : null);
		dbImportDefinition.setTableName(tableNameField.getText());
		dbImportDefinition.setImportFilePathOrData(importFilePathOrDataField.getText(), false);
		// First item is "by file extension", which means no explicit data type
		final String selectedDataType = getRequiredSelectedItem(dataTypeCombo, "dataType");
		if (!selectedDataType.equals(dataTypeCombo.getItems()[0])) {
			dbImportDefinition.setDataType(DataType.getFromString(selectedDataType));
		}
		dbImportDefinition.setLog(fileLogBox.isSelected());
		dbImportDefinition.setEncoding(Charset.forName(encodingCombo.getText()));
		dbImportDefinition.setSeparator(separatorCombo.getText().charAt(0));
		dbImportDefinition.setStringQuote(StringUtilities.isNotEmpty(stringQuoteCombo.getText()) ? stringQuoteCombo.getText().charAt(0) : null);
		dbImportDefinition.setEscapeStringQuote(escapeStringQuoteCombo.getText().charAt(0));
		dbImportDefinition.setInterpretEscapeSequences(interpretEscapeSequencesBox.isSelected());
		dbImportDefinition.setNoHeaders(noHeadersBox.isSelected());
		dbImportDefinition.setNullValueString(nullValueStringCombo.getText());
		dbImportDefinition.setCompleteCommit(onlyCommitOnFullSuccessBox.isSelected());
		dbImportDefinition.setCreateNewIndexIfNeeded(createNewIndexIfNeededBox.isSelected());
		dbImportDefinition.setDeactivateForeignKeyConstraints(deactivateForeignKeyConstraintsBox.isEnabled() && deactivateForeignKeyConstraintsBox.isSelected());
		dbImportDefinition.setDeactivateTriggers(deactivateTriggersBox.isEnabled() && deactivateTriggersBox.isSelected());
		dbImportDefinition.setAllowUnderfilledLines(allowUnderfilledLinesBox.isSelected());
		dbImportDefinition.setRemoveSurplusEmptyTrailingColumns(removeSurplusEmptyTrailingColumnsBox.isSelected());
		dbImportDefinition.setImportMode(ImportMode.getFromString(getRequiredSelectedItem(importModeCombo, "importMode")));
		dbImportDefinition.setDuplicateMode(DuplicateMode.getFromString(getRequiredSelectedItem(duplicateModeCombo, "duplicateMode")));
		dbImportDefinition.setUpdateNullData(updateWithNullDataBox.isSelected());
		dbImportDefinition.setKeycolumns(StringSplitter.splitAndTrimList(keyColumnsField.getText()));
		dbImportDefinition.setCreateTable(createTableBox.isSelected());
		dbImportDefinition.setStructureFilePath(structureFilePathField.getText());
		// The data path field was never read, so a data path (XPath, JSON path, sheet name) entered in the GUI was ignored
		dbImportDefinition.setDataPath(dataPathField.isEnabled() && StringUtilities.isNotBlank(dataPathField.getText()) ? dataPathField.getText().trim() : null);
		if (schemaFilePathField.isEnabled() && StringUtilities.isNotBlank(schemaFilePathField.getText())) {
			dbImportDefinition.setSchemaFilePath(schemaFilePathField.getText());
		}
		dbImportDefinition.setMapping(mappingField.getText());
		dbImportDefinition.setAdditionalInsertValues(additionalInsertValuesField.getText());
		dbImportDefinition.setAdditionalUpdateValues(additionalUpdateValuesField.getText());
		dbImportDefinition.setTrimData(trimDataBox.isSelected());
		dbImportDefinition.setLogErroneousData(logErroneousDataBox.isSelected());
		// null stands for no usage of zip password, but GUI field text is always not null, so use empty field as deactivation of zip password
		dbImportDefinition.setZipPassword(StringUtilities.isEmpty(zipPasswordField.getPassword()) ? null : zipPasswordField.getPassword());
		dbImportDefinition.setKdbxPassword(kdbxPasswordField.getPassword());
		dbImportDefinition.setDatabaseTimeZone(getRequiredSelectedItem(databaseTimezoneCombo, "databaseTimezone"));
		dbImportDefinition.setImportDataTimeZone(getRequiredSelectedItem(importDataTimezoneCombo, "importDataTimezone"));

		if (StringUtilities.isNotBlank(importDateFormatField.getText()) && importDateFormatField.isEnabled()) {
			dbImportDefinition.setDateFormat(importDateFormatField.getText());
		}

		if (StringUtilities.isNotBlank(importDateTimeFormatField.getText()) && importDateTimeFormatField.isEnabled()) {
			dbImportDefinition.setDateTimeFormat(importDateTimeFormatField.getText());
		}

		if (StringUtilities.isNotBlank(batchBlockSizeField.getText()) && batchBlockSizeField.isEnabled()) {
			try {
				dbImportDefinition.setBatchBlockSize(Integer.parseInt(batchBlockSizeField.getText()));
			} catch (@SuppressWarnings("unused") final NumberFormatException e) {
				// Do nothing
			}
		}

		if (noSingleModeBox.isSelected()) {
			dbImportDefinition.setPreventBatchFallbackToSingleLineOnErrors(noSingleModeBox.isSelected());
		}

		return dbImportDefinition;
	}

	/**
	 * Sets the configuration by definition.
	 *
	 * @param dbImportDefinition
	 *            the new configuration by definition
	 * @throws Exception
	 *             the exception
	 */
	private void setConfigurationByDefinition(final DbImportDefinition dbImportDefinition) throws Exception {
		for (final String dbTypeItem : dbTypeCombo.getItems()) {
			if (DbVendor.getDbVendorByName(dbTypeItem) == dbImportDefinition.getDbVendor()) {
				dbTypeCombo.setText(dbTypeItem);
				break;
			}
		}

		hostField.setText(dbImportDefinition.getHostnameAndPort());
		dbNameField.setText(dbImportDefinition.getDbName());
		userField.setText(dbImportDefinition.getUsername());
		passwordField.setText(dbImportDefinition.getPassword() == null ? "" : new String(dbImportDefinition.getPassword()));
		secureConnectionBox.setSelected(dbImportDefinition.isSecureConnection());
		trustStoreFilePathField.setText(dbImportDefinition.getTrustStoreFile() == null ? "" : dbImportDefinition.getTrustStoreFile().getAbsolutePath());
		trustStorePasswordField.setText(dbImportDefinition.getTrustStorePassword() == null ? "" : new String(dbImportDefinition.getTrustStorePassword()));
		zipPasswordField.setText(dbImportDefinition.getZipPassword() == null ? "" : new String(dbImportDefinition.getZipPassword()));
		kdbxPasswordField.setText(dbImportDefinition.getKdbxPassword() == null ? "" : new String(dbImportDefinition.getKdbxPassword()));

		tableNameField.setText(dbImportDefinition.getTableName());
		importFilePathOrDataField.setText(dbImportDefinition.getImportFilePathOrData());

		structureFilePathField.setText(dbImportDefinition.getStructureFilePath());
		dataPathField.setText(dbImportDefinition.getDataPath() == null ? "" : dbImportDefinition.getDataPath());
		schemaFilePathField.setText(dbImportDefinition.getSchemaFilePath() == null ? "" : dbImportDefinition.getSchemaFilePath());

		// Falls back to the first item "by file extension"
		// (the former setSelectedItem(0) passed the Integer 0, which is no item and was silently ignored)
		if (dbImportDefinition.getDataType() == null || !selectItem(dataTypeCombo, dbImportDefinition.getDataType().toString())) {
			dataTypeCombo.setText(dataTypeCombo.getItems()[0]);
		}

		fileLogBox.setSelected(dbImportDefinition.isLog());

		selectItem(encodingCombo, dbImportDefinition.getEncoding().name());

		selectItem(separatorCombo, Character.toString(dbImportDefinition.getSeparator()));

		if (dbImportDefinition.getStringQuote() == null) {
			// Empty text means no string quote
			stringQuoteCombo.setText("");
		} else {
			selectItem(stringQuoteCombo, Character.toString(dbImportDefinition.getStringQuote()));
		}

		selectItem(escapeStringQuoteCombo, Character.toString(dbImportDefinition.getEscapeStringQuote()));

		interpretEscapeSequencesBox.setSelected(dbImportDefinition.isInterpretEscapeSequences());

		noHeadersBox.setSelected(dbImportDefinition.isNoHeaders());

		// selectItem() prefers the exact match, so "NULL", "Null" and "null" stay distinct
		selectItem(nullValueStringCombo, dbImportDefinition.getNullValueString());

		onlyCommitOnFullSuccessBox.setSelected(dbImportDefinition.isCompleteCommit());
		createNewIndexIfNeededBox.setSelected(dbImportDefinition.isCreateNewIndexIfNeeded());
		deactivateForeignKeyConstraintsBox.setSelected(dbImportDefinition.isDeactivateForeignKeyConstraints());
		deactivateTriggersBox.setSelected(dbImportDefinition.isDeactivateTriggers());
		allowUnderfilledLinesBox.setSelected(dbImportDefinition.isAllowUnderfilledLines());
		removeSurplusEmptyTrailingColumnsBox.setSelected(dbImportDefinition.isRemoveSurplusEmptyTrailingColumns());

		if (!selectItem(importModeCombo, dbImportDefinition.getImportMode().toString())) {
			throw new DbImportException("Invalid import mode");
		}

		if (!selectItem(duplicateModeCombo, dbImportDefinition.getDuplicateMode().toString())) {
			throw new DbImportException("Invalid duplicate mode");
		}

		importDateFormatField.setText(dbImportDefinition.getDateFormat());
		importDateTimeFormatField.setText(dbImportDefinition.getDateTimeFormat());

		updateWithNullDataBox.setSelected(dbImportDefinition.isUpdateNullData());

		keyColumnsField.setText(StringUtilities.join(dbImportDefinition.getKeycolumns(), ", "));

		createTableBox.setSelected(dbImportDefinition.isCreateTable());

		mappingField.setText(dbImportDefinition.getMapping());

		additionalInsertValuesField.setText(dbImportDefinition.getAdditionalInsertValues());

		additionalUpdateValuesField.setText(dbImportDefinition.getAdditionalUpdateValues());

		selectItem(databaseTimezoneCombo, dbImportDefinition.getDatabaseTimeZone());

		selectItem(importDataTimezoneCombo, dbImportDefinition.getImportDataTimeZone());

		trimDataBox.setSelected(dbImportDefinition.isTrimData());

		logErroneousDataBox.setSelected(dbImportDefinition.isLogErroneousData());

		batchBlockSizeField.setText(Integer.toString(dbImportDefinition.getBatchBlockSize()));

		noSingleModeBox.setSelected(dbImportDefinition.isPreventBatchFallbackToSingleLineOnErrors());

		checkButtonStatus();
	}

	/**
	 * Returns the item matching the current text of the DropDown, preferring an exact match over a
	 * case-insensitive one. Returns null if the text is invalid or only a partial input that was not
	 * accepted yet (DropDown.getText() may return such a partial text while it is still valid).
	 */
	private static String getSelectedItem(final DropDown dropDown) {
		final String text = dropDown.getText();
		if (text == null) {
			return null;
		}
		for (final String item : dropDown.getItems()) {
			if (item.equals(text)) {
				return item;
			}
		}
		for (final String item : dropDown.getItems()) {
			if (item.equalsIgnoreCase(text)) {
				return item;
			}
		}
		return null;
	}

	/**
	 * Like {@link #getSelectedItem(DropDown)}, but throws a descriptive exception instead of returning null.
	 * Used for the fixed-list DropDowns, whose value must be one of the items.
	 */
	private static String getRequiredSelectedItem(final DropDown dropDown, final String fieldLabelKey) throws Exception {
		final String selectedItem = getSelectedItem(dropDown);
		if (selectedItem == null) {
			throw new Exception("Invalid value for '" + LangResources.get(fieldLabelKey) + "': '" + (dropDown.getText() == null ? "" : dropDown.getText()) + "'");
		}
		return selectedItem;
	}

	/**
	 * Shows the item matching the given value (exact match preferred, then case-insensitive).
	 * If there is no such item, the value itself is shown, but only if the DropDown allows custom values.
	 *
	 * @return true if a matching item was found
	 */
	private static boolean selectItem(final DropDown dropDown, final String value) {
		final String valueToSelect = value == null ? "" : value;
		for (final String item : dropDown.getItems()) {
			if (item.equals(valueToSelect)) {
				dropDown.setText(item);
				return true;
			}
		}
		for (final String item : dropDown.getItems()) {
			if (item.equalsIgnoreCase(valueToSelect)) {
				dropDown.setText(item);
				return true;
			}
		}
		if (dropDown.isAllowCustomValues()) {
			dropDown.setText(valueToSelect);
		}
		return false;
	}

	/**
	 * Check button status.
	 */
	private void checkButtonStatus() {
		// null while the typed text is no (complete) valid entry
		final String selectedDbType = getSelectedItem(dbTypeCombo);
		final String selectedImportMode = getSelectedItem(importModeCombo);

		if (DbVendor.SQLite.toString().equalsIgnoreCase(selectedDbType)
				|| DbVendor.Derby.toString().equalsIgnoreCase(selectedDbType)) {
			hostField.setEnabled(false);
			userField.setEnabled(false);
			passwordField.setEnabled(false);
			secureConnectionBox.setEnabled(false);
			trustStoreFilePathField.setEnabled(false);
			trustStoreFileButton.setEnabled(false);
			createTrustStoreFileButton.setEnabled(false);
			trustStorePasswordField.setEnabled(false);

			connectionCheckButton.setEnabled(StringUtilities.isNotBlank(dbNameField.getText()));
		} else {
			hostField.setEnabled(true);
			userField.setEnabled(true);
			passwordField.setEnabled(true);
			secureConnectionBox.setEnabled(
					DbVendor.Oracle.toString().equalsIgnoreCase(selectedDbType)
					|| DbVendor.MySQL.toString().equalsIgnoreCase(selectedDbType)
					|| DbVendor.MariaDB.toString().equalsIgnoreCase(selectedDbType)
					|| DbVendor.MsSQL.toString().equalsIgnoreCase(selectedDbType));
			trustStoreFilePathField.setEnabled(secureConnectionBox.isEnabled() && secureConnectionBox.isSelected());
			trustStoreFileButton.setEnabled(secureConnectionBox.isEnabled() && secureConnectionBox.isSelected());
			createTrustStoreFileButton.setEnabled(DbVendor.Oracle.toString().equalsIgnoreCase(selectedDbType)
					&& secureConnectionBox.isEnabled() && secureConnectionBox.isSelected() && StringUtilities.isNotBlank(hostField.getText()));
			trustStorePasswordField.setEnabled(secureConnectionBox.isEnabled() && secureConnectionBox.isSelected() && StringUtilities.isNotBlank(trustStoreFilePathField.getText()));

			connectionCheckButton.setEnabled(
					StringUtilities.isNotBlank(dbNameField.getText())
					&& StringUtilities.isNotBlank(hostField.getText())
					&& StringUtilities.isNotBlank(userField.getText()) || DbVendor.Cassandra.toString().equalsIgnoreCase(selectedDbType)
					&& StringUtilities.isNotBlank(passwordField.getPassword()));
		}

		DataType dataType;
		try {
			dataType = DataType.getFromString(getSelectedItem(dataTypeCombo));
		} catch (@SuppressWarnings("unused") final Exception e) {
			dataType = null;
		}
		if (dataType == null) {
			separatorCombo.setEnabled(true);
			stringQuoteCombo.setEnabled(true);
			escapeStringQuoteCombo.setEnabled(true);
			interpretEscapeSequencesBox.setEnabled(true);
			noHeadersBox.setEnabled(true);
			nullValueStringCombo.setEnabled(true);
			allowUnderfilledLinesBox.setEnabled(true);
			removeSurplusEmptyTrailingColumnsBox.setEnabled(true);
			tableNameField.setEnabled(true);
			createTableBox.setEnabled(true);
			updateWithNullDataBox.setEnabled(true);
			trimDataBox.setEnabled(true);
			importModeCombo.setEnabled(true);
			duplicateModeCombo.setEnabled(true);
			keyColumnsField.setEnabled(true);
			mappingField.setEnabled(true);
			additionalInsertValuesField.setEnabled(true);
			additionalUpdateValuesField.setEnabled(true);
			dataPathField.setEnabled(true);
			schemaFilePathField.setEnabled(true);
			schemaFileButton.setEnabled(true);
			kdbxPasswordField.setEnabled(true);
		} else {
			switch (dataType) {
				case CSV:
					separatorCombo.setEnabled(true);
					stringQuoteCombo.setEnabled(true);
					escapeStringQuoteCombo.setEnabled(true);
					interpretEscapeSequencesBox.setEnabled(true);
					noHeadersBox.setEnabled(true);
					nullValueStringCombo.setEnabled(true);
					allowUnderfilledLinesBox.setEnabled(true);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(true);
					tableNameField.setEnabled(true);
					createTableBox.setEnabled(true);
					updateWithNullDataBox.setEnabled(true);
					trimDataBox.setEnabled(true);
					importModeCombo.setEnabled(true);
					duplicateModeCombo.setEnabled(true);
					keyColumnsField.setEnabled(true);
					mappingField.setEnabled(true);
					additionalInsertValuesField.setEnabled(true);
					additionalUpdateValuesField.setEnabled(true);
					dataPathField.setEnabled(false);
					schemaFilePathField.setEnabled(false);
					schemaFileButton.setEnabled(false);
					kdbxPasswordField.setEnabled(false);
					break;
				case EXCEL:
					separatorCombo.setEnabled(false);
					stringQuoteCombo.setEnabled(false);
					escapeStringQuoteCombo.setEnabled(false);
					interpretEscapeSequencesBox.setEnabled(false);
					noHeadersBox.setEnabled(true);
					nullValueStringCombo.setEnabled(true);
					allowUnderfilledLinesBox.setEnabled(true);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(false);
					tableNameField.setEnabled(true);
					createTableBox.setEnabled(true);
					updateWithNullDataBox.setEnabled(true);
					trimDataBox.setEnabled(true);
					importModeCombo.setEnabled(true);
					duplicateModeCombo.setEnabled(true);
					keyColumnsField.setEnabled(true);
					mappingField.setEnabled(true);
					additionalInsertValuesField.setEnabled(true);
					additionalUpdateValuesField.setEnabled(true);
					dataPathField.setEnabled(true);
					schemaFilePathField.setEnabled(false);
					schemaFileButton.setEnabled(false);
					kdbxPasswordField.setEnabled(false);
					break;
				case JSON:
					separatorCombo.setEnabled(false);
					stringQuoteCombo.setEnabled(false);
					escapeStringQuoteCombo.setEnabled(false);
					interpretEscapeSequencesBox.setEnabled(false);
					noHeadersBox.setEnabled(false);
					nullValueStringCombo.setEnabled(false);
					allowUnderfilledLinesBox.setEnabled(false);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(false);
					tableNameField.setEnabled(true);
					createTableBox.setEnabled(true);
					updateWithNullDataBox.setEnabled(true);
					trimDataBox.setEnabled(true);
					importModeCombo.setEnabled(true);
					duplicateModeCombo.setEnabled(true);
					keyColumnsField.setEnabled(true);
					mappingField.setEnabled(true);
					additionalInsertValuesField.setEnabled(true);
					additionalUpdateValuesField.setEnabled(true);
					dataPathField.setEnabled(true);
					schemaFilePathField.setEnabled(true);
					schemaFileButton.setEnabled(true);
					kdbxPasswordField.setEnabled(false);
					break;
				case YAML:
					separatorCombo.setEnabled(false);
					stringQuoteCombo.setEnabled(false);
					escapeStringQuoteCombo.setEnabled(false);
					interpretEscapeSequencesBox.setEnabled(false);
					noHeadersBox.setEnabled(false);
					nullValueStringCombo.setEnabled(false);
					allowUnderfilledLinesBox.setEnabled(false);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(false);
					tableNameField.setEnabled(true);
					createTableBox.setEnabled(true);
					updateWithNullDataBox.setEnabled(true);
					trimDataBox.setEnabled(true);
					importModeCombo.setEnabled(true);
					duplicateModeCombo.setEnabled(true);
					keyColumnsField.setEnabled(true);
					mappingField.setEnabled(true);
					additionalInsertValuesField.setEnabled(true);
					additionalUpdateValuesField.setEnabled(true);
					dataPathField.setEnabled(true);
					schemaFilePathField.setEnabled(false);
					schemaFileButton.setEnabled(false);
					kdbxPasswordField.setEnabled(false);
					break;
				case KDBX:
					separatorCombo.setEnabled(false);
					stringQuoteCombo.setEnabled(false);
					escapeStringQuoteCombo.setEnabled(false);
					interpretEscapeSequencesBox.setEnabled(false);
					noHeadersBox.setEnabled(false);
					nullValueStringCombo.setEnabled(false);
					allowUnderfilledLinesBox.setEnabled(false);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(false);
					tableNameField.setEnabled(true);
					createTableBox.setEnabled(true);
					updateWithNullDataBox.setEnabled(true);
					trimDataBox.setEnabled(false);
					importModeCombo.setEnabled(true);
					duplicateModeCombo.setEnabled(true);
					keyColumnsField.setEnabled(true);
					mappingField.setEnabled(true);
					additionalInsertValuesField.setEnabled(true);
					additionalUpdateValuesField.setEnabled(true);
					// A data path is not supported for KDBX (rejected by DbImportDefinition.checkParameters())
					dataPathField.setEnabled(false);
					schemaFilePathField.setEnabled(false);
					schemaFileButton.setEnabled(false);
					kdbxPasswordField.setEnabled(true);
					break;
				case PARQUET:
					separatorCombo.setEnabled(false);
					stringQuoteCombo.setEnabled(false);
					escapeStringQuoteCombo.setEnabled(false);
					interpretEscapeSequencesBox.setEnabled(false);
					noHeadersBox.setEnabled(false);
					nullValueStringCombo.setEnabled(false);
					allowUnderfilledLinesBox.setEnabled(false);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(false);
					tableNameField.setEnabled(true);
					createTableBox.setEnabled(true);
					updateWithNullDataBox.setEnabled(true);
					trimDataBox.setEnabled(false);
					importModeCombo.setEnabled(true);
					duplicateModeCombo.setEnabled(true);
					keyColumnsField.setEnabled(true);
					mappingField.setEnabled(true);
					additionalInsertValuesField.setEnabled(true);
					additionalUpdateValuesField.setEnabled(true);
					// Parquet is typed and has no data path (rejected by DbImportDefinition.checkParameters())
					dataPathField.setEnabled(false);
					schemaFilePathField.setEnabled(false);
					schemaFileButton.setEnabled(false);
					kdbxPasswordField.setEnabled(false);
					break;
				case ODS:
					separatorCombo.setEnabled(false);
					stringQuoteCombo.setEnabled(false);
					escapeStringQuoteCombo.setEnabled(false);
					interpretEscapeSequencesBox.setEnabled(false);
					noHeadersBox.setEnabled(true);
					nullValueStringCombo.setEnabled(true);
					allowUnderfilledLinesBox.setEnabled(true);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(false);
					tableNameField.setEnabled(true);
					createTableBox.setEnabled(true);
					updateWithNullDataBox.setEnabled(true);
					trimDataBox.setEnabled(true);
					importModeCombo.setEnabled(true);
					duplicateModeCombo.setEnabled(true);
					keyColumnsField.setEnabled(true);
					mappingField.setEnabled(true);
					additionalInsertValuesField.setEnabled(true);
					additionalUpdateValuesField.setEnabled(true);
					dataPathField.setEnabled(true);
					schemaFilePathField.setEnabled(false);
					schemaFileButton.setEnabled(false);
					kdbxPasswordField.setEnabled(false);
					break;
				case SQL:
					separatorCombo.setEnabled(false);
					stringQuoteCombo.setEnabled(false);
					escapeStringQuoteCombo.setEnabled(false);
					interpretEscapeSequencesBox.setEnabled(false);
					noHeadersBox.setEnabled(false);
					nullValueStringCombo.setEnabled(false);
					allowUnderfilledLinesBox.setEnabled(false);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(false);
					tableNameField.setEnabled(false);
					createTableBox.setEnabled(false);
					updateWithNullDataBox.setEnabled(false);
					trimDataBox.setEnabled(false);
					importModeCombo.setEnabled(false);
					duplicateModeCombo.setEnabled(false);
					keyColumnsField.setEnabled(false);
					mappingField.setEnabled(false);
					additionalInsertValuesField.setEnabled(false);
					additionalUpdateValuesField.setEnabled(false);
					dataPathField.setEnabled(false);
					schemaFilePathField.setEnabled(false);
					schemaFileButton.setEnabled(false);
					kdbxPasswordField.setEnabled(false);
					break;
				case VCF:
					separatorCombo.setEnabled(false);
					stringQuoteCombo.setEnabled(false);
					escapeStringQuoteCombo.setEnabled(false);
					interpretEscapeSequencesBox.setEnabled(false);
					noHeadersBox.setEnabled(false);
					nullValueStringCombo.setEnabled(false);
					allowUnderfilledLinesBox.setEnabled(false);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(false);
					tableNameField.setEnabled(true);
					createTableBox.setEnabled(true);
					updateWithNullDataBox.setEnabled(true);
					trimDataBox.setEnabled(false);
					importModeCombo.setEnabled(true);
					duplicateModeCombo.setEnabled(true);
					keyColumnsField.setEnabled(true);
					mappingField.setEnabled(true);
					additionalInsertValuesField.setEnabled(true);
					additionalUpdateValuesField.setEnabled(true);
					// A data path is not supported for VCF (rejected by DbImportDefinition.checkParameters())
					dataPathField.setEnabled(false);
					schemaFilePathField.setEnabled(false);
					schemaFileButton.setEnabled(false);
					kdbxPasswordField.setEnabled(false);
					break;
				case XML:
					separatorCombo.setEnabled(false);
					stringQuoteCombo.setEnabled(false);
					escapeStringQuoteCombo.setEnabled(false);
					interpretEscapeSequencesBox.setEnabled(false);
					noHeadersBox.setEnabled(false);
					nullValueStringCombo.setEnabled(true);
					allowUnderfilledLinesBox.setEnabled(false);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(false);
					tableNameField.setEnabled(true);
					createTableBox.setEnabled(true);
					updateWithNullDataBox.setEnabled(true);
					trimDataBox.setEnabled(true);
					importModeCombo.setEnabled(true);
					duplicateModeCombo.setEnabled(true);
					keyColumnsField.setEnabled(true);
					mappingField.setEnabled(true);
					additionalInsertValuesField.setEnabled(true);
					additionalUpdateValuesField.setEnabled(true);
					dataPathField.setEnabled(true);
					schemaFilePathField.setEnabled(true);
					schemaFileButton.setEnabled(true);
					kdbxPasswordField.setEnabled(false);
					break;
				default:
					// default CSV
					separatorCombo.setEnabled(true);
					stringQuoteCombo.setEnabled(true);
					escapeStringQuoteCombo.setEnabled(true);
					interpretEscapeSequencesBox.setEnabled(true);
					noHeadersBox.setEnabled(true);
					nullValueStringCombo.setEnabled(true);
					allowUnderfilledLinesBox.setEnabled(true);
					removeSurplusEmptyTrailingColumnsBox.setEnabled(true);
					tableNameField.setEnabled(true);
					createTableBox.setEnabled(true);
					updateWithNullDataBox.setEnabled(true);
					trimDataBox.setEnabled(true);
					importModeCombo.setEnabled(true);
					duplicateModeCombo.setEnabled(true);
					keyColumnsField.setEnabled(true);
					mappingField.setEnabled(true);
					additionalInsertValuesField.setEnabled(true);
					additionalUpdateValuesField.setEnabled(true);
					dataPathField.setEnabled(false);
					schemaFilePathField.setEnabled(false);
					schemaFileButton.setEnabled(false);
					kdbxPasswordField.setEnabled(false);
					break;
			}
		}
		mappingField.setBackground(mappingField.isEnabled() ? Color.WHITE : Color.LIGHT_GRAY);

		if (DbVendor.Oracle.toString().equalsIgnoreCase(selectedDbType)
				|| DbVendor.MySQL.toString().equalsIgnoreCase(selectedDbType)
				|| DbVendor.MariaDB.toString().equalsIgnoreCase(selectedDbType)) {
			deactivateForeignKeyConstraintsBox.setEnabled(true);
		} else {
			deactivateForeignKeyConstraintsBox.setEnabled(false);
		}

		if (DbVendor.Oracle.toString().equalsIgnoreCase(selectedDbType)) {
			deactivateTriggersBox.setEnabled(true);
		} else {
			deactivateTriggersBox.setEnabled(false);
		}

		if (additionalInsertValuesField.isEnabled()) {
			additionalInsertValuesField.setEnabled(
					ImportMode.CLEARINSERT.toString().equalsIgnoreCase(selectedImportMode)
					|| ImportMode.INSERT.toString().equalsIgnoreCase(selectedImportMode)
					|| ImportMode.UPSERT.toString().equalsIgnoreCase(selectedImportMode));
		}
		additionalInsertValuesField.setBackground(additionalInsertValuesField.isEnabled() ? Color.WHITE : Color.LIGHT_GRAY);

		if (additionalUpdateValuesField.isEnabled()) {
			additionalUpdateValuesField.setEnabled(
					ImportMode.UPDATE.toString().equalsIgnoreCase(selectedImportMode)
					|| ImportMode.UPSERT.toString().equalsIgnoreCase(selectedImportMode));
		}
		additionalUpdateValuesField.setBackground(additionalUpdateValuesField.isEnabled() ? Color.WHITE : Color.LIGHT_GRAY);

		createCompleteStructureFileButton.setEnabled(StringUtilities.isNotBlank(structureFilePathField.getText()));
	}

	/**
	 * Import.
	 *
	 * @param dbImportDefinition
	 *            the database csv import definition
	 * @param dbImportGui
	 *            the database csv import gui
	 * @throws Exception
	 */
	private void importData(final DbImportDefinition dbImportDefinition, final DbImportGui dbImportGui) throws Exception {
		try {
			dbImportDefinition.checkParameters();
			if (!new DbDriverSupplier(this, dbImportDefinition.getDbVendor()).supplyDriver(DbImport.APPLICATION_NAME, DbImport.CONFIGURATION_FILE)) {
				throw new DbImportException("Cannot acquire database driver for database vendor: " + dbImportDefinition.getDbVendor());
			}
		} catch (final Exception e) {
			new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
			return;
		}

		if (!dbImportDefinition.isInlineData()) {
			if (dbImportDefinition.getImportFilePathOrData().contains("?") || dbImportDefinition.getImportFilePathOrData().contains("*") || "*".equals(dbImportDefinition.getTableName())) {
				final int lastSeparator = Math.max(dbImportDefinition.getImportFilePathOrData().lastIndexOf("/"), dbImportDefinition.getImportFilePathOrData().lastIndexOf("\\"));
				// A pattern without directory (e.g. "*.csv") refers to the current directory
				String directoryPath = lastSeparator < 0 ? "." : dbImportDefinition.getImportFilePathOrData().substring(0, lastSeparator);
				directoryPath = Utilities.replaceUsersHome(directoryPath);
				final String filePattern = dbImportDefinition.getImportFilePathOrData().substring(lastSeparator + 1);
				if (directoryPath.contains("?") || directoryPath.contains("*")) {
					throw new DbImportException("Import directory path contains wildcards, but wildcards only allowed for filenames: " + (directoryPath));
				} else if (!new File(directoryPath).exists()) {
					throw new DbImportException("Import path does not exist: " + (directoryPath));
				} else if (!new File((directoryPath)).isDirectory()) {
					throw new DbImportException("Import path is not a directory: " + (directoryPath));
				} else {
					final List<File> filesToImport = FileUtilities.getFilesByPattern(new File(directoryPath), filePattern.replace(".", "\\.").replace("?", ".").replace("*", ".*"), false);
					if (filesToImport.size() == 0) {
						throw new DbImportException("Import file pattern has no matching files: " + (directoryPath));
					} else {
						Collections.sort(filesToImport);
						multiImportFiles(dbImportGui, dbImportDefinition, filesToImport, dbImportDefinition.getTableName());
					}
				}
			} else {
				if (!new File(dbImportDefinition.getImportFilePathOrData()).exists()) {
					throw new DbImportException("Import file does not exist: " + (dbImportDefinition.getImportFilePathOrData()));
				} else if (new File(dbImportDefinition.getImportFilePathOrData()).isDirectory()) {
					throw new DbImportException("Import path is a directory: " + (dbImportDefinition.getImportFilePathOrData()));
				} else {
					importFileOrData(dbImportGui, dbImportDefinition, dbImportDefinition.getTableName(), dbImportDefinition.getImportFilePathOrData());
				}
			}
		} else {
			importFileOrData(dbImportGui, dbImportDefinition, dbImportDefinition.getTableName(), dbImportDefinition.getImportFilePathOrData());
		}
	}

	private void importFileOrData(final DbImportGui dbImportGui, final DbImportDefinition dbImportDefinition, final String tableNameToImport, final String filePathOrImportData) {
		try {
			final DbImportWorker worker = dbImportDefinition.getConfiguredWorker(null, false, tableNameToImport, filePathOrImportData);
			final ProgressDialog<DbImportWorker> progressDialog = new ProgressDialog<>(this, DbImport.APPLICATION_NAME, null, worker);
			final Result result = progressDialog.open();

			if (result == Result.CANCELED) {
				new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME, LangResources.get("error.canceledbyuser")).withDialogStyle(DialogStyle.WARNING).open();
			} else if (result == Result.ERROR) {
				final Exception e = worker.getError();
				if (e instanceof DbImportException) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				} else {
					final String stacktrace = ExceptionUtilities.getStackTrace(e);
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getClass().getSimpleName() + ":\n" + e.getMessage() + "\n\n" + stacktrace).withDialogStyle(DialogStyle.ERROR).open();
				}
			} else {
				final LocalDateTime start = worker.getStartTime();
				final LocalDateTime end = worker.getEndTime();

				String resultText = LangResources.get("start") + ": " + DateUtilities.formatDate(DateUtilities.YYYY_MM_DD_HHMMSS, start) + "\n"
						+ LangResources.get("end") + ": " + DateUtilities.formatDate(DateUtilities.YYYY_MM_DD_HHMMSS, end) + "\n"
						+ LangResources.get("timeelapsed") + ": " + DateUtilities.getHumanReadableTimespan(Duration.between(start, end), true);

				resultText += "\n" + worker.getResultStatistics();

				Color backgroundColor = null;
				if (worker.getNotImportedItems().size() > 0) {
					backgroundColor = ModernUi.DANGER_LIGHT;
				}
				new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME, LangResources.get("result") + ":\n" + resultText).withDialogStyle(backgroundColor != null ? DialogStyle.ERROR : DialogStyle.INFORMATION).withBackgroundColor(backgroundColor != null ? ModernUi.DANGER_LIGHT : ModernUi.SUCCESS_LIGHT).open();
			}
		} catch (final Exception e) {
			new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
		}
	}

	private void multiImportFiles(final DbImportGui dbImportGui, final DbImportDefinition dbImportDefinition, final List<File> filesToImport, final String tableName) {
		try {
			final DbImportMultiWorker worker = new DbImportMultiWorker(dbImportDefinition, filesToImport, tableName);
			final DualProgressDialog<DbImportMultiWorker> progressDialog = new DualProgressDialog<>(this, DbImport.APPLICATION_NAME, "{0} / {1}", worker);
			final Result result = progressDialog.open();

			if (result == Result.CANCELED) {
				new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME, LangResources.get("error.canceledbyuser")).withDialogStyle(DialogStyle.WARNING).open();
			} else if (result == Result.ERROR) {
				final Exception e = worker.getError();
				if (e instanceof DbImportException) {
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
				} else {
					final String stacktrace = ExceptionUtilities.getStackTrace(e);
					new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getClass().getSimpleName() + ":\n" + e.getMessage() + "\n\n" + stacktrace).withDialogStyle(DialogStyle.ERROR).open();
				}
			} else {
				Color backgroundColor = null;
				if (worker.wasErroneous()) {
					backgroundColor = ModernUi.DANGER_LIGHT;
				}
				new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME, LangResources.get("result") + ":\n" + worker.getResult()).withDialogStyle(backgroundColor != null ? DialogStyle.ERROR : DialogStyle.INFORMATION).withBackgroundColor(backgroundColor != null ? ModernUi.DANGER_LIGHT : ModernUi.SUCCESS_LIGHT).open();
			}
		} catch (final Exception e) {
			new QuestionDialog(dbImportGui, DbImport.APPLICATION_NAME + " ERROR", "ERROR:\n" + e.getMessage()).withDialogStyle(DialogStyle.ERROR).open();
		}
	}

	private File selectFile(final String currentPath, final String text) {
		// Starts in the nearest existing directory of the current path
		return SwingDialogUtilities.chooseFileToOpen(this, DbImport.APPLICATION_NAME + " " + text, StringUtilities.isBlank(currentPath) ? System.getProperty("user.home") : currentPath);
	}

	/**
	 * Sets up the default values of the application configuration.
	 *
	 * @param applicationConfiguration the application configuration
	 */
	public static void setupDefaultConfig(final ConfigurationProperties applicationConfiguration) {
		applicationConfiguration.setupDefaultConfig();
	}

	/**
	 * Activates or deactivates the daily update check and schedules the next check for tomorrow.
	 *
	 * @param checkboxStatus true to activate the daily update check
	 */
	@Override
	protected void setDailyUpdateCheckStatus(final boolean checkboxStatus) {
		applicationConfiguration.set(ApplicationConfigurationProperties.CONFIG_KEY_DAILY_UPDATE_CHECK, checkboxStatus);
		applicationConfiguration.set(ApplicationConfigurationProperties.CONFIG_KEY_NEXT_DAILY_UPDATE_CHECK, LocalDateTime.now().plusDays(1));
		applicationConfiguration.save();
	}

	/**
	 * Returns whether the daily update check is activated.
	 *
	 * @return true if the daily update check is activated
	 */
	@Override
	protected Boolean isDailyUpdateCheckActivated() {
		return applicationConfiguration.getBoolean(ApplicationConfigurationProperties.CONFIG_KEY_DAILY_UPDATE_CHECK);
	}

	/**
	 * Returns whether the daily update check is activated, due and a network connection is available.
	 *
	 * @return true if the daily update check should be executed now
	 */
	protected boolean dailyUpdateCheckIsPending() {
		return applicationConfiguration.getBoolean(ApplicationConfigurationProperties.CONFIG_KEY_DAILY_UPDATE_CHECK)
				&& (applicationConfiguration.getDate(ApplicationConfigurationProperties.CONFIG_KEY_NEXT_DAILY_UPDATE_CHECK) == null || applicationConfiguration.getDate(ApplicationConfigurationProperties.CONFIG_KEY_NEXT_DAILY_UPDATE_CHECK).isBefore(LocalDateTime.now()))
				&& NetworkUtilities.checkForNetworkConnection();
	}
}
