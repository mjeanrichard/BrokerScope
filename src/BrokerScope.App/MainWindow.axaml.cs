using Avalonia.Controls;
using Avalonia.Input;
using Avalonia.Interactivity;
using Avalonia.Platform.Storage;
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
        TreeList.DoubleTapped += (_, _) => ToggleSelected();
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
        if (tree.SelectedRow is not { } row)
        {
            return;
        }

        switch (e.Key)
        {
            case Key.Right:
                tree.Expand(row);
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
