using Avalonia.Controls;
using Avalonia.Input;
using Avalonia.Interactivity;

namespace BrokerScope.App;

/// <summary>
/// Explicit keyboard navigation for row lists: Up/Down, PageUp/PageDown, Home/End
/// move the selection and keep the selected row in view and focused.
/// </summary>
internal static class ListNavigation
{
    private const double DefaultRowHeight = 26;

    public static void Attach(ListBox list)
    {
        ArgumentNullException.ThrowIfNull(list);
        list.AddHandler(InputElement.KeyDownEvent, OnKeyDown, RoutingStrategies.Tunnel);
    }

    /// <summary>Focuses the selected row (or the list when nothing is selected).</summary>
    public static void FocusSelection(ListBox list)
    {
        ArgumentNullException.ThrowIfNull(list);
        int index = list.SelectedIndex;
        if (index >= 0)
        {
            list.ScrollIntoView(index);
            if (list.ContainerFromIndex(index) is { } container && container.Focus(NavigationMethod.Directional))
            {
                return;
            }
        }

        list.Focus(NavigationMethod.Directional);
    }

    private static void OnKeyDown(object? sender, KeyEventArgs e)
    {
        if (e.Handled || sender is not ListBox list || e.KeyModifiers != KeyModifiers.None || e.Source is TextBox)
        {
            return;
        }

        int count = list.ItemCount;
        if (count == 0)
        {
            return;
        }

        int current = list.SelectedIndex;
        int page = PageSize(list, current);
        int target = e.Key switch
        {
            Key.Up => current < 0 ? 0 : current - 1,
            Key.Down => current + 1,
            Key.PageUp => current < 0 ? 0 : current - page,
            Key.PageDown => current < 0 ? page : current + page,
            Key.Home => 0,
            Key.End => count - 1,
            _ => -2,
        };

        if (target == -2)
        {
            return;
        }

        target = Math.Clamp(target, 0, count - 1);
        list.SelectedIndex = target;
        FocusSelection(list);
        e.Handled = true;
    }

    private static int PageSize(ListBox list, int current)
    {
        double rowHeight = list.ContainerFromIndex(Math.Max(current, 0))?.Bounds.Height ?? 0;
        if (rowHeight <= 1)
        {
            rowHeight = DefaultRowHeight;
        }

        return Math.Max(1, (int)(list.Bounds.Height / rowHeight) - 1);
    }
}
