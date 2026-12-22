using Avalonia.Controls;
using Avalonia.Input;
using Avalonia.Interactivity;
using Avalonia.Platform.Storage;
using Avalonia.Threading;
using BrokerScope.App.ViewModels;

namespace BrokerScope.App;

public partial class MainWindow : Window
{
    private readonly MainViewModel _viewModel;

    /// <summary>For the XAML previewer only.</summary>
    public MainWindow()
        : this(new MainViewModel())
    {
    }

    public MainWindow(MainViewModel viewModel)
    {
        ArgumentNullException.ThrowIfNull(viewModel);
        InitializeComponent();
        _viewModel = viewModel;
        DataContext = viewModel;
        viewModel.Recording.PickPath = PickRecordingPathAsync;
        TreeList.AddHandler(KeyDownEvent, OnTreeKeyDown, RoutingStrategies.Tunnel);
        ListNavigation.Attach(TreeList);
        ListNavigation.Attach(MessageList);
        TreeList.DoubleTapped += (_, _) => ToggleSelected();
        AddHandler(KeyDownEvent, OnWindowKeyDown, RoutingStrategies.Tunnel);
        viewModel.Details.PropertyChanged += (_, e) =>
        {
            if (e.PropertyName == nameof(DetailsViewModel.IsFollowing) && viewModel.Details.IsFollowing)
            {
                // Back to live: show the top of the list, where the newest messages arrive.
                Dispatcher.UIThread.Post(() =>
                {
                    if (MessageList.ItemCount > 0)
                    {
                        MessageList.ScrollIntoView(0);
                    }
                });
            }
        };

        viewModel.PropertyChanged += (_, e) =>
        {
            if (e.PropertyName == nameof(MainViewModel.PageIndex) && viewModel.IsMonitorPage)
            {
                Dispatcher.UIThread.Post(() => ListNavigation.FocusSelection(TreeList), DispatcherPriority.Loaded);
            }
        };
    }

    /// <summary>Ctrl+1..5 switch pages; F6 moves focus between the topic tree and the message list.</summary>
    private void OnWindowKeyDown(object? sender, KeyEventArgs e)
    {
        if (e.KeyModifiers == KeyModifiers.Control && e.Key is >= Key.D1 and <= Key.D5)
        {
            _viewModel.PageIndex = e.Key - Key.D1;
            e.Handled = true;
        }
        else if (e.Key == Key.F6 && e.KeyModifiers is KeyModifiers.None or KeyModifiers.Shift && _viewModel.IsMonitorPage)
        {
            bool inTree = TreeList.IsKeyboardFocusWithin;
            ListNavigation.FocusSelection(inTree && _viewModel.Details.HasSelection ? MessageList : TreeList);
            e.Handled = true;
        }
    }

    private void ToggleSelected()
    {
        if (_viewModel.Tree.SelectedRow is { } row)
        {
            _viewModel.Tree.Toggle(row);
        }
    }

    private void OnTreeKeyDown(object? sender, KeyEventArgs e)
    {
        TopicTreeViewModel tree = _viewModel.Tree;
        if (tree.SelectedRow is not { } row || e.KeyModifiers != KeyModifiers.None)
        {
            return;
        }

        switch (e.Key)
        {
            case Key.Right:
                if (row.IsExpanded)
                {
                    // Already open: go to the first child.
                    int index = tree.Rows.IndexOf(row);
                    if (index + 1 < tree.Rows.Count && tree.Rows[index + 1].Depth > row.Depth)
                    {
                        tree.SelectedRow = tree.Rows[index + 1];
                    }
                }
                else
                {
                    tree.Expand(row);
                }

                ListNavigation.FocusSelection(TreeList);
                e.Handled = true;
                break;
            case Key.Left:
                if (row.IsExpanded)
                {
                    tree.Collapse(row);
                }
                else
                {
                    tree.SelectParent();
                }

                ListNavigation.FocusSelection(TreeList);
                e.Handled = true;
                break;
            case Key.Enter:
                tree.Toggle(row);
                e.Handled = true;
                break;
        }
    }

    private async Task<string?> PickRecordingPathAsync(bool singleFile)
    {
        if (singleFile)
        {
            IStorageFile? file = await StorageProvider.SaveFilePickerAsync(new FilePickerSaveOptions
            {
                Title = "Recording file",
                DefaultExtension = "jsonl",
                SuggestedFileName = "recording.jsonl",
                FileTypeChoices = [new FilePickerFileType("JSON Lines") { Patterns = ["*.jsonl"] }],
            });
            return file?.TryGetLocalPath();
        }

        IReadOnlyList<IStorageFolder> folders = await StorageProvider.OpenFolderPickerAsync(new FolderPickerOpenOptions
        {
            Title = "Recordings folder",
        });
        return folders.Count > 0 ? folders[0].TryGetLocalPath() : null;
    }
}
