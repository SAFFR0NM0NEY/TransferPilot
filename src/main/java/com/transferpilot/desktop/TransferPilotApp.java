package com.transferpilot.desktop;

import com.transferpilot.jobs.*;
import javafx.application.Application;
import javafx.application.Platform;
import javafx.beans.property.ReadOnlyObjectWrapper;
import javafx.collections.*;
import javafx.collections.transformation.FilteredList;
import javafx.geometry.Insets;
import javafx.scene.Scene;
import javafx.scene.AccessibleRole;
import javafx.geometry.Pos;
import javafx.css.PseudoClass;
import javafx.scene.control.*;
import javafx.scene.layout.*;
import javafx.stage.FileChooser;
import javafx.stage.Stage;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;

/** Native shell. All service ownership/initialization is off the FX thread; only redacted frames enter tables. */
public final class TransferPilotApp extends Application {
    private Stage window;
    private Path data;
    private Path applicationRoot;
    private DownloadQueueService service;
    private DownloadQueueService.Subscription subscription;
    private SnapshotBridge bridge;
    private final ExecutorService lifecycle = Executors.newSingleThreadExecutor(r -> new Thread(r, "transferpilot-desktop-lifecycle"));
    private final BorderPane root = new BorderPane();
    private final Label message = new Label("Opening local workspace and recovering saved state…");
    private final Label health = new Label("Loading");
    private final Label details = new Label("Select a transfer to see durable progress and safe diagnostics.");
    private final FlowPane cards = new FlowPane(10, 10);
    private final List<Label> countCards = new ArrayList<>();
    private final Label settingsState = new Label();
    private final Label diagnostics = new Label();
    private final Label storageInfo = new Label("Retained storage: unknown. Refresh while transfers are idle to inspect known evidence.");
    private final Button refreshStorage = new Button("Refresh storage figures");
    private final Button startQueue = new Button("Start Queue");
    private final Button add = new Button("Add Download");
    private final Button retryOpen = new Button("Retry opening workspace");
    private final Button retryClose = new Button("Retry safe shutdown");
    private final Spinner<Integer> concurrency = new Spinner<>(1, 4, 2);
    private final Button apply = new Button("Save limit");
    private final Map<String, Button> actions = new LinkedHashMap<>();
    private final Map<String, ToggleButton> navigation = new LinkedHashMap<>();
    private final ObservableList<Row> rows = FXCollections.observableArrayList(row -> new javafx.beans.Observable[]{row.value});
    private final Map<String, Row> keyedRows = new LinkedHashMap<>();
    private final FilteredList<Row> visible = new FilteredList<>(rows);
    private final TableView<Row> table = new TableView<>(visible);
    private final TextField search = new TextField();
    private final ComboBox<String> historyFilter = new ComboBox<>();
    private ProgressSnapshot frame;
    private String page = "Dashboard";
    private boolean opening, closing, commandBusy, settingInitialized;
    private boolean inspectingStorage;

    /** A stable row identity lets cells refresh while selection survives incoming snapshots. */
    static final class Row {
        final String id;
        final ReadOnlyObjectWrapper<ProgressSnapshot.JobProgress> value;
        Row(ProgressSnapshot.JobProgress job) { id = job.id(); value = new ReadOnlyObjectWrapper<>(job); }
        ProgressSnapshot.JobProgress job() { return value.get(); }
    }

    @Override public void start(Stage stage) {
        window = stage;
        try {
            if(System.getProperty("transferpilot.startupError")!=null) throw new IllegalStateException("Startup arguments unavailable.");
            Path code = Path.of(PackagedLauncher.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            applicationRoot = code.getParent().getParent(); // Packaged app/transferpilot.jar -> image root.
            data = DesktopDataLocation.resolve(getParameters().getRaw(), System.getProperties(), System.getenv(), applicationRoot);
        } catch (Exception invalid) {
            Alert alert = new Alert(Alert.AlertType.ERROR, "TransferPilot cannot read its startup options or select its data folder. Check writable temporary storage and LOCALAPPDATA, or use --data-dir followed by a writable folder outside bundled app/runtime files. No fallback history was created and no existing data was moved.", ButtonType.CLOSE);
            alert.setTitle("TransferPilot startup"); alert.setHeaderText("Data location unavailable");
            alert.getDialogPane().getStylesheets().add(getClass().getResource("desktop.css").toExternalForm());
            alert.showAndWait(); Platform.exit(); return;
        }
        Platform.setImplicitExit(false);
        root.setPadding(new Insets(0));
        root.setId("workspace"); health.setId("health"); message.setId("message");
        startQueue.setId("start-queue"); add.setId("add-download");
        apply.setId("save-limit"); concurrency.setId("concurrency");
        for (String name : List.of("Active", "Waiting", "Held", "Completed", "Failed", "Limit")) {
            Label number = new Label("—"); number.getStyleClass().add("metric-value"); number.setId("count-" + name.toLowerCase(Locale.ROOT));
            Label caption = new Label(name.equals("Limit") ? "Concurrency" : name); caption.getStyleClass().add("secondary");
            VBox card = new VBox(7, caption, number); card.getStyleClass().add("metric-card"); card.setMinWidth(116);
            card.setAccessibleRole(AccessibleRole.TEXT); countCards.add(number); cards.getChildren().add(card);
        }
        VBox header = new VBox(10, new Label("LOCAL DESKTOP BETA"), headerActions(), message, retryOpen, retryClose);
        header.getStyleClass().add("header");
        message.setWrapText(true);
        retryOpen.setVisible(false); retryOpen.setManaged(false);
        retryOpen.setId("retry-open"); retryClose.setId("retry-close");
        retryClose.setVisible(false); retryClose.setManaged(false);
        retryOpen.setOnAction(e -> open()); retryClose.setOnAction(e -> shutdown());
        startQueue.setOnAction(e -> command(() -> service.async().start()));
        add.setOnAction(e -> addDialog());
        BorderPane content = new BorderPane(); content.setId("content"); content.setTop(header);
        root.setLeft(sidebar()); root.setCenter(content);
        createTable();
        search.setPromptText("Search filenames or status"); search.setAccessibleText("Search history");
        search.textProperty().addListener((o, a, b) -> filter());
        historyFilter.getItems().setAll("All history", "Completed", "Failed", "Held / interrupted");
        search.setId("history-search"); historyFilter.setId("history-filter"); settingsState.setId("settings-state");
        historyFilter.setValue("All history"); historyFilter.valueProperty().addListener((o, a, b) -> filter());
        historyFilter.setAccessibleText("Filter history by outcome");
        search.setPrefColumnCount(28); search.setMaxWidth(Double.MAX_VALUE);
        concurrency.setAccessibleText("Maximum concurrent downloads, one to four");
        concurrency.setTooltip(new Tooltip("Save commits the limit. Active transfers are never silently cancelled."));
        refreshStorage.setId("refresh-storage"); storageInfo.setId("storage-info");
        refreshStorage.setOnAction(e -> inspectStorage());
        for (Label label : List.of(settingsState, diagnostics, storageInfo, details)) { label.setWrapText(true); label.setMinWidth(0); label.setMaxWidth(Double.MAX_VALUE); }
        add.getStyleClass().add("primary"); startQueue.getStyleClass().add("outline");
        add.setAccessibleHelp("Add a real HTTP or HTTPS download. Ownership handoff is off by default.");
        startQueue.setAccessibleHelp("Enable dispatch for this session. Opening TransferPilot never starts queued downloads.");
        apply.setOnAction(e -> saveConcurrency());
        showPage("Dashboard"); updateControls();
        var display = javafx.stage.Screen.getPrimary().getVisualBounds();
        Scene scene = new Scene(root, Math.min(1280, display.getWidth() - 48), Math.min(820, display.getHeight() - 96));
        scene.getStylesheets().add(Objects.requireNonNull(getClass().getResource("desktop.css")).toExternalForm());
        stage.setScene(scene); stage.setTitle("TransferPilot"); stage.setMinWidth(Math.min(960, display.getWidth() - 32)); stage.setMinHeight(Math.min(640, display.getHeight() - 48));
        stage.setOnCloseRequest(e -> { e.consume(); requestClose(); });
        stage.show(); open();
    }
    private HBox headerActions() {
        Region spacer = new Region(); HBox.setHgrow(spacer, Priority.ALWAYS);
        HBox line = new HBox(10, health, spacer, startQueue, add); line.setAlignment(Pos.CENTER_LEFT);
        health.setMinWidth(0); return line;
    }

    private VBox sidebar() {
        Label brand = new Label("TransferPilot"); brand.getStyleClass().add("brand");
        ToggleGroup group = new ToggleGroup();
        Label section = new Label("WORKSPACE"); section.getStyleClass().add("eyebrow");
        VBox box = new VBox(9, brand, section); box.getStyleClass().add("sidebar");
        box.setPrefWidth(192); box.setMinWidth(192); box.setPadding(new Insets(24, 16, 20, 16));
        for (String name : List.of("Dashboard", "Transfers", "History", "Settings")) {
            ToggleButton button = new ToggleButton(name); button.setToggleGroup(group); button.setMaxWidth(Double.MAX_VALUE);
            button.setId("nav-" + name.toLowerCase(Locale.ROOT));
            button.getStyleClass().add("nav-item"); button.setAlignment(Pos.CENTER_LEFT);
            button.setAccessibleHelp("Show " + name + ". Selected section is indicated by text and highlight.");
            button.setOnAction(e -> showPage(name)); navigation.put(name, button); box.getChildren().add(button);
        }
        Region spacer = new Region(); VBox.setVgrow(spacer, Priority.ALWAYS);
        Label beta = new Label("Independent beta\nLocal storage · English"); beta.setWrapText(true); beta.getStyleClass().add("secondary");
        box.getChildren().addAll(spacer, beta); return box;
    }

    private void createTable() {
        table.setPlaceholder(emptyState("Ready when you are", "Add a download, then choose Start Queue. Nothing starts automatically."));
        table.setId("transfers");
        table.setAccessibleText("Transfers with received and durably confirmed progress");
        table.setFixedCellSize(64);
        column("Filename", 210, ProgressSnapshot.JobProgress::filename);
        column("Status", 135, j -> Presentation.status(j.state()));
        TableColumn<Row, ProgressSnapshot.JobProgress> progress = new TableColumn<>("Progress");
        progress.setSortable(false);
        progress.setPrefWidth(155); progress.setCellValueFactory(c -> c.getValue().value);
        progress.setCellFactory(c -> new TableCell<>() {
            private final ProgressBar bar = new ProgressBar();
            private final Label percent = new Label();
            private final VBox content = new VBox(5, percent, bar);
            { bar.setMaxWidth(Double.MAX_VALUE); percent.getStyleClass().add("progress-caption"); }
            @Override protected void updateItem(ProgressSnapshot.JobProgress j, boolean empty) {
                super.updateItem(j, empty);
                if (empty || j == null) { setGraphic(null); return; }
                bar.setProgress(j.percentage() == null
                        ? j.state() == ProgressSnapshot.State.DOWNLOADING ? ProgressIndicator.INDETERMINATE_PROGRESS : 0
                        : j.percentage() / 100);
                percent.setText(Presentation.percentage(j)); bar.setAccessibleText(j.filename() + ": " + Presentation.percentage(j));
                bar.pseudoClassStateChanged(PseudoClass.getPseudoClass("verified"), j.completed());
                setGraphic(content);
            }
        });
        table.getColumns().add(progress);
        column("Received / total", 165, j -> Presentation.bytes(j.bytesReceived()) + " / " + (j.totalBytes() == null ? "unknown" : Presentation.bytes(j.totalBytes())));
        column("Durable", 100, j -> Presentation.bytes(j.confirmedBytes()));
        column("Speed", 105, Presentation::speed);
        column("ETA", 80, j -> Presentation.eta(j.etaSeconds()));
        column("Queue", 65, j -> j.state() == ProgressSnapshot.State.WAITING ? Integer.toString(j.position()) : "—");
        table.getSelectionModel().selectedItemProperty().addListener((o, a, b) -> { updateDetails(); updateControls(); });
        table.setColumnResizePolicy(TableView.UNCONSTRAINED_RESIZE_POLICY);
        for (String action : List.of("Pause", "Resume", "Cancel", "Retry", "Remove membership")) {
            Button button = new Button(action); button.setOnAction(e -> selectedCommand(action)); actions.put(action, button);
            button.setId("action-" + action.toLowerCase(Locale.ROOT).replace(' ', '-'));
            button.setAccessibleHelp(action.equals("Remove membership") ? "Remove queue membership only; files and history are retained." : action + " the selected transfer when its current capability allows it.");
        }
    }
    private VBox emptyState(String title, String explanation) {
        Label heading = new Label(title); heading.getStyleClass().add("empty-title");
        Label text = new Label(explanation); text.setWrapText(true); text.setMaxWidth(380); text.getStyleClass().add("secondary");
        VBox state = new VBox(10, heading, text); state.setAlignment(Pos.CENTER); state.setPadding(new Insets(30)); return state;
    }
    private void column(String name, int width, Function<ProgressSnapshot.JobProgress, String> text) {
        TableColumn<Row, ProgressSnapshot.JobProgress> c = new TableColumn<>(name);
        c.setSortable(false);
        c.setPrefWidth(width); c.setCellValueFactory(v -> v.getValue().value);
        c.setCellFactory(v -> new TableCell<>() {
            @Override protected void updateItem(ProgressSnapshot.JobProgress j, boolean empty) {
                super.updateItem(j, empty); setText(empty || j == null ? null : text.apply(j));
                setTooltip(empty || j == null ? null : new Tooltip(text.apply(j)));
                getStyleClass().removeAll("success", "warning", "error", "neutral");
                if (!empty && j != null && name.equals("Status")) getStyleClass().add(Presentation.tone(j.state()));
            }
        }); table.getColumns().add(c);
    }

    private void showPage(String name) {
        page = name; navigation.get(name).setSelected(true);
        navigation.forEach((label, button) -> button.setAccessibleText(label + (label.equals(name) ? ", current section" : "")));
        Label title = new Label(name); title.getStyleClass().add("page-title");
        Label subtitle = new Label(switch (name) {
            case "Dashboard" -> "Your local download workspace at a glance.";
            case "Transfers" -> "Manage individual transfers. Actions follow each transfer’s current state.";
            case "History" -> "Completed transactions and retained work that may need attention.";
            default -> "Local execution settings and non-destructive diagnostics.";
        }); subtitle.getStyleClass().add("secondary"); subtitle.setWrapText(true);
        VBox body = new VBox(14, new VBox(5, title, subtitle)); body.getStyleClass().add("panel"); body.setMinWidth(0);
        if (name.equals("Settings")) {
            TextField location = new TextField(data.toString()); location.setEditable(false); location.setAccessibleText("Local data location, read only");
            location.setId("data-location");
            VBox execution = section("Download execution", labelFor("Maximum concurrent downloads (1–4)", concurrency), new HBox(12, concurrency, apply), settingsState);
            VBox storage = section("Storage and recovery", labelFor("Local data location (read only)", location), location, diagnostics, refreshStorage, storageInfo);
            body.getChildren().addAll(execution, storage);
            ScrollPane scroll = new ScrollPane(body); scroll.setFitToWidth(true); scroll.getStyleClass().add("page-scroll");
            ((BorderPane)root.getCenter()).setCenter(scroll); updateControls(); return;
        } else {
            if (name.equals("Dashboard")) body.getChildren().add(cards);
            if (name.equals("History")) { HBox filters = new HBox(12, search, historyFilter); HBox.setHgrow(search, Priority.ALWAYS); body.getChildren().add(filters); }
            if (!name.equals("Dashboard")) body.getChildren().add(new FlowPane(8, 8, actions.values().toArray(Button[]::new)));
            table.setPlaceholder(name.equals("History") ? emptyState("No matching history", "Try another filename or outcome filter. Stored files and evidence are never deleted here.") : emptyState("Ready when you are", "Add a download, then choose Start Queue. Held transfers need an explicit Resume or Retry."));
            body.getChildren().add(table); VBox.setVgrow(table, Priority.ALWAYS);
            if (!details.getStyleClass().contains("details")) details.getStyleClass().add("details");
            ScrollPane detailPane = new ScrollPane(details); detailPane.setFitToWidth(true); detailPane.setPrefViewportHeight(78); detailPane.setMaxHeight(120); detailPane.setMinHeight(64); detailPane.getStyleClass().add("details-pane"); body.getChildren().add(detailPane);
        }
        ((BorderPane)root.getCenter()).setCenter(body); filter();
    }
    private VBox section(String title, javafx.scene.Node... content) {
        Label heading = new Label(title); heading.getStyleClass().add("section-title");
        VBox box = new VBox(12, heading); box.getStyleClass().add("settings-section"); box.getChildren().addAll(content); return box;
    }
    private void inspectStorage() {
        if (service == null || closing || inspectingStorage) return;
        inspectingStorage = true; storageInfo.setText("Inspecting known ownership evidence… No files will be changed."); updateControls();
        service.async().retainedStorage().whenComplete((result, error) -> Platform.runLater(() -> {
            inspectingStorage = false;
            storageInfo.setText(error == null ? Presentation.storage(result) : "Retained storage: unknown. Inspection was unavailable; no cleanup was attempted. Check workspace access and try again when idle.");
            updateControls();
        }));
    }

    private void open() {
        if (opening || service != null || closing) return;
        opening = true; retryOpen.setVisible(false); retryOpen.setManaged(false); updateControls();
        CompletableFuture.supplyAsync(() -> {
            try {
                if("windows-beta".equals(System.getProperty("transferpilot.distribution"))) DesktopDataLocation.validatePackagedTarget(data,applicationRoot);
                return new DownloadQueueService(data);
            }
            catch (Exception e) { throw new CompletionException(e); }
        }, lifecycle).whenComplete((created, error) -> Platform.runLater(() -> {
            opening = false;
            if (error != null) {
                notice("Workspace cannot be opened. It may be locked by another TransferPilot instance, inaccessible, or require recovery. Close the other instance and retry.", "error");
                retryOpen.setVisible(true); retryOpen.setManaged(true); health.setText("Workspace unavailable");
            } else {
                service = created;
                bridge = new SnapshotBridge(Platform::runLater, this::render);
                subscription = service.subscribe(bridge);
                bridge.accept(service.progress());
                notice("Workspace recovered. Opening this window does not start downloads. Use Start Queue; held entries require an explicit Resume or Retry.", "secondary");
            }
            if (closing) { if (service != null) shutdown(); else finishClose(); }
            updateControls();
        }));
    }

    private void render(ProgressSnapshot snapshot) {
        frame = snapshot;
        Set<String> present = new HashSet<>();
        for (var job : snapshot.jobs()) {
            present.add(job.id()); Row row = keyedRows.get(job.id());
            if (row == null) { row = new Row(job); keyedRows.put(job.id(), row); rows.add(row); }
            else if (!row.job().equals(job)) row.value.set(job);
        }
        rows.removeIf(r -> !present.contains(r.id)); keyedRows.keySet().retainAll(present);
        var q = snapshot.queue();
        int[] values = {q.active(), q.waiting(), q.held(), q.completed(), q.failed(), q.concurrency()};
        String[] names = {"Active", "Waiting", "Held", "Completed", "Failed", "Limit"};
        for (int i = 0; i < values.length; i++) { countCards.get(i).setText(Integer.toString(values[i])); countCards.get(i).getParent().setAccessibleText(names[i] + ": " + values[i]); }
        health.setText(Presentation.status(q.state()) + " • Dispatch " + (q.dispatchEnabled() ? "active" : "stopped"));
        health.getStyleClass().removeAll("success", "warning");
        health.getStyleClass().add(q.degraded() || snapshot.observabilityDegraded() ? "warning" : "success");
        settingsState.setText("Committed concurrency: " + q.concurrency() + "   |   " + health.getText());
        if (!settingInitialized) { concurrency.getValueFactory().setValue(q.concurrency()); settingInitialized = true; }
        long holds = snapshot.jobs().stream().filter(j -> j.state() == ProgressSnapshot.State.RECOVERY_HOLD || j.state() == ProgressSnapshot.State.CONFLICT).count();
        diagnostics.setText("Recovery/conflict holds: " + holds + " • " + (q.degraded() ? "Service needs attention" : "Service healthy")
                + " • " + (snapshot.observabilityDegraded() ? "Live updates degraded" : "Live updates healthy")
                + "\nEvidence is preserved. Storage figures are an on-demand observation, not a live or complete disk-usage total.");
        updateDetails(); updateControls();
    }
    private void filter() {
        Row selected = table.getSelectionModel().getSelectedItem();
        String term = search.getText().toLowerCase(Locale.ROOT);
        visible.setPredicate(row -> {
            var j = row.job();
            if (!page.equals("History")) return true;
            if (!Presentation.history(j.state())) return false;
            if (!(j.filename() + " " + Presentation.status(j.state())).toLowerCase(Locale.ROOT).contains(term)) return false;
            return switch (historyFilter.getValue()) {
                case "Completed" -> j.completed();
                case "Failed" -> j.state() == ProgressSnapshot.State.FAILED;
                case "Held / interrupted" -> !j.completed() && j.state() != ProgressSnapshot.State.FAILED && j.state() != ProgressSnapshot.State.CANCELLED && j.state() != ProgressSnapshot.State.REMOVED;
                default -> true;
            };
        });
        if (selected != null && visible.contains(selected)) table.getSelectionModel().select(selected);
    }
    private void updateDetails() {
        Row row = table.getSelectionModel().getSelectedItem();
        if (row == null) { details.setText("Select a transfer to see durable progress and safe diagnostics."); return; }
        var j = row.job();
        details.setText(j.filename() + " • " + j.id() + "\n" + Presentation.guidance(j)
                + "\nReceived: " + Presentation.bytes(j.bytesReceived()) + " • Durable: " + Presentation.bytes(j.confirmedBytes())
                + " • Restored: " + Presentation.bytes(j.restoredBytes()) + " • New: " + Presentation.bytes(j.newlyReceivedBytes())
                + " • Verified completion: " + j.completed() + (j.failureCode() == null ? "" : " • Error: " + j.failureCode()));
    }
    private void updateControls() {
        boolean ready = service != null && frame != null && !closing && !commandBusy && !frame.queue().shuttingDown();
        add.setDisable(!ready); startQueue.setDisable(!ready || frame.queue().dispatchEnabled() || frame.queue().degraded());
        apply.setDisable(!ready); concurrency.setDisable(!ready);
        refreshStorage.setDisable(!ready || inspectingStorage || frame.queue().active() > 0);
        refreshStorage.setTooltip(new Tooltip("Read-only inspection. Pause or finish active transfers before requesting fresh storage figures."));
        Row selected = table.getSelectionModel().getSelectedItem();
        for (var entry : actions.entrySet()) {
            boolean allowed = false;
            if (ready && selected != null) {
                var a = selected.job().actions();
                allowed = switch (entry.getKey()) { case "Pause" -> a.pause(); case "Resume" -> a.resume(); case "Cancel" -> a.cancel(); case "Retry" -> a.retry(); default -> a.remove(); };
            }
            entry.getValue().setDisable(!allowed);
        }
    }
    private void selectedCommand(String action) {
        Row row = table.getSelectionModel().getSelectedItem(); if (row == null) return;
        String id = row.id;
        command(() -> switch (action) {
            case "Pause" -> service.async().pause(id); case "Resume" -> service.async().resume(id);
            case "Cancel" -> service.async().cancel(id); case "Retry" -> service.async().retry(id);
            default -> service.async().remove(id);
        });
    }
    private void command(java.util.function.Supplier<CompletionStage<DownloadQueueService.CommandResult>> work) {
        command(work, "Command rejected or could not be committed. The service revalidates capabilities; review the current state and workspace access.");
    }
    private void command(java.util.function.Supplier<CompletionStage<DownloadQueueService.CommandResult>> work, String rejection) {
        if (commandBusy || closing) return;
        commandBusy = true; notice("Submitting command…", "secondary"); updateControls();
        work.get().whenComplete((result, error) -> Platform.runLater(() -> {
            commandBusy = false;
            bridge.accept(service.progress());
            notice(error == null ? Presentation.command(result) : rejection, error != null ? "error" : result == DownloadQueueService.CommandResult.ACCEPTED ? "warning" : "success");
            updateControls();
        }));
    }
    private void saveConcurrency() {
        int requested = concurrency.getValue();
        try { Presentation.concurrency(requested, frame.queue().active()); }
        catch (IllegalArgumentException invalid) { notice(invalid.getMessage(), "error"); return; }
        command(() -> service.async().setConcurrency(requested), "Concurrency change rejected or not committed. The limit cannot be below occupied execution slots, which may have changed since the displayed snapshot. Pause transfers or wait for completion; otherwise check workspace access. The committed limit remains shown in Settings.");
    }

    private void addDialog() {
        Dialog<Void> dialog = new Dialog<>(); dialog.initOwner(window); dialog.setTitle("Add Download");
        dialog.setHeaderText("Add a local transfer"); dialog.setResizable(true);
        dialog.getDialogPane().getStylesheets().add(getClass().getResource("desktop.css").toExternalForm());
        TextField url = new TextField(); url.setPromptText("https://example.org/file");
        url.setId("download-url");
        TextField destination = new TextField(); destination.setPrefColumnCount(42);
        destination.setPromptText("Choose a new file in an existing folder"); destination.setMaxWidth(Double.MAX_VALUE);
        destination.setId("download-destination");
        TextField sha = new TextField(); sha.setPromptText("Optional: 64 hexadecimal characters");
        sha.setId("download-sha");
        Label filename = new Label("Filename: —");
        destination.textProperty().addListener((o, a, b) -> { try { filename.setText("Filename: " + Path.of(b).getFileName()); } catch (RuntimeException e) { filename.setText("Filename: invalid path"); } });
        Button browse = new Button("Browse…");
        browse.setMinWidth(Region.USE_PREF_SIZE);
        browse.setAccessibleText("Choose destination file");
        browse.setOnAction(e -> { FileChooser chooser = new FileChooser(); chooser.setTitle("Choose a new destination file"); var file = chooser.showSaveDialog(window); if (file != null) destination.setText(file.toPath().toString()); });
        CheckBox handoff = new CheckBox("Release ownership witness after durable verified completion");
        handoff.setWrapText(true);
        handoff.setId("download-handoff");
        Label explanation = new Label("Optional and off by default. After handoff the file is user-managed; completed history does not prove it still exists or has not been replaced. Ambiguous evidence is retained."); explanation.setWrapText(true); explanation.setMaxWidth(Double.MAX_VALUE); explanation.getStyleClass().add("secondary");
        Label validation = new Label(); validation.setWrapText(true); validation.setMaxWidth(Double.MAX_VALUE);
        validation.setId("download-validation"); validation.getStyleClass().add("error");
        HBox destinationLine = new HBox(10, destination, browse); HBox.setHgrow(destination, Priority.ALWAYS);
        VBox form = new VBox(10, labelFor("Download URL", url), url, labelFor("Destination file (existing parent folder required)", destination),
                destinationLine, filename, labelFor("Expected SHA-256", sha), sha, new Separator(), handoff, explanation, validation);
        filename.setWrapText(true); filename.getStyleClass().add("secondary");
        form.setPadding(new Insets(8, 2, 8, 2)); form.setMinWidth(0);
        ScrollPane scroll = new ScrollPane(form); scroll.setFitToWidth(true); scroll.setPrefViewportHeight(430); scroll.getStyleClass().add("form-scroll");
        dialog.getDialogPane().setContent(scroll); dialog.getDialogPane().setPrefWidth(640);
        dialog.getDialogPane().setMaxHeight(Math.max(480, javafx.stage.Screen.getPrimary().getVisualBounds().getHeight() - 80));
        url.setAccessibleText("Download URL"); url.setAccessibleHelp("HTTP or HTTPS only. Credentials and fragments are not accepted. The source URL is not shown in main views.");
        destination.setAccessibleText("Destination file"); sha.setAccessibleText("Optional expected SHA-256");
        handoff.setAccessibleHelp(explanation.getText());
        ButtonType submit = new ButtonType("Add to queue", ButtonBar.ButtonData.OK_DONE);
        dialog.getDialogPane().getButtonTypes().addAll(submit, ButtonType.CANCEL);
        Button submitButton = (Button) dialog.getDialogPane().lookupButton(submit);
        submitButton.setDefaultButton(true); submitButton.getStyleClass().add("primary");
        ((Button)dialog.getDialogPane().lookupButton(ButtonType.CANCEL)).setCancelButton(true);
        boolean[] submitting = {false};
        dialog.setOnCloseRequest(e -> { if (submitting[0]) e.consume(); });
        dialog.setOnShown(e -> Platform.runLater(url::requestFocus));
        submitButton.setId("submit-download");
        submitButton.addEventFilter(javafx.event.ActionEvent.ACTION, event -> {
            event.consume();
            com.transferpilot.download.DownloadRequest request;
            try { request = Presentation.request(url.getText(), destination.getText(), sha.getText()); }
            catch (IllegalArgumentException invalid) { validation.setText(invalid.getMessage()); validation.setAccessibleText("Validation error. " + invalid.getMessage()); return; }
            submitting[0] = true;
            form.setDisable(true); submitButton.setDisable(true);
            dialog.getDialogPane().lookupButton(ButtonType.CANCEL).setDisable(true);
            validation.setText("Validating destination and committing queue entry…");
            service.async().submit(request, handoff.isSelected()).whenComplete((id, error) -> Platform.runLater(() -> {
                submitting[0] = false;
                if (error == null) { dialog.close(); notice("Download added to the queue. " + (frame != null && frame.queue().dispatchEnabled() ? "Session dispatch is already active." : "Use Start Queue to begin."), "success"); }
                else {
                    form.setDisable(false); submitButton.setDisable(false); dialog.getDialogPane().lookupButton(ButtonType.CANCEL).setDisable(false);
                    validation.setText("Download was not added. Choose an unused destination in an existing writable folder. A destination conflict, inaccessible workspace or unsupported filesystem can prevent submission. Existing files are never overwritten.");
                }
            }));
        });
        dialog.showAndWait();
    }
    private static Label labelFor(String text, Control control) { Label label = new Label(text); label.setLabelFor(control); return label; }

    private void requestClose() {
        if (closing) return;
        if (frame != null && frame.queue().active() > 0) {
            ButtonType close = new ButtonType("Pause and close", ButtonBar.ButtonData.OK_DONE);
            Alert alert = new Alert(Alert.AlertType.CONFIRMATION, "Downloads are still running. Safe shutdown requests pause and waits for durable state and owned workers. The window stays open if shutdown is incomplete.", close, ButtonType.CANCEL);
            alert.getDialogPane().getStylesheets().add(getClass().getResource("desktop.css").toExternalForm());
            alert.initOwner(window); alert.setTitle("Close TransferPilot safely"); alert.setHeaderText("Active downloads");
            if (alert.showAndWait().orElse(ButtonType.CANCEL) != close) return;
        }
        closing = true; updateControls();
        if (opening) { notice("Waiting for workspace initialization before safe shutdown…", "warning"); return; }
        if (service == null) finishClose(); else shutdown();
    }
    private void shutdown() {
        closing = true; updateControls(); retryClose.setVisible(false); retryClose.setManaged(false);
        notice("Safely stopping dispatch, pausing active work and waiting for persistence and worker release…", "warning");
        // Dedicated lifecycle executor also allows retries after QueueCommands has been closed by the service.
        CompletableFuture.supplyAsync(() -> {
            try { return service.shutdown(Duration.ofSeconds(15)); }
            catch (java.io.IOException e) { throw new CompletionException(e); }
        }, lifecycle)
                .whenComplete((result, error) -> Platform.runLater(() -> {
                    if (error == null && result.complete()) finishClose();
                    else {
                        notice("Shutdown is incomplete. The window remains open; required work or resources may still be owned. Retry safe shutdown. Do not close the launch terminal.", "error");
                        retryClose.setVisible(true); retryClose.setManaged(true);
                    }
                }));
    }
    private void finishClose() {
        if (bridge != null) bridge.close(); if (subscription != null) subscription.close();
        lifecycle.shutdown(); window.hide(); Platform.exit();
    }
    private void notice(String text, String tone) {
        message.setText(text); message.setAccessibleText(text);
        message.getStyleClass().removeAll("error", "warning", "success", "secondary"); message.getStyleClass().add(tone);
    }
}
