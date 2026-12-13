using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Threading.Tasks;
using Zen.DbAccess.Attributes;

namespace Zen.DbAccess.Utils;

internal static class ColumnNameMapUtils
{
    public static PropertyInfo? GetModelPropertyForDbColumn(Type classType, string dbCol, Dictionary<string, List<DbNameAttribute>> customColumnNames)
    {
        var p = classType.GetProperty(dbCol);

        if (p != null)
            return p;

        p = classType
            .GetProperties()
            .FirstOrDefault(x => PropertyMatches(x, dbCol, customColumnNames));

        if (p != null)
            return p;

        var lCol = dbCol.ToLower();

        p = classType.GetProperty(lCol);

        if (p != null)
            return p;

        string[] parts = lCol.Split('_', StringSplitOptions.RemoveEmptyEntries);
        StringBuilder sbCol = new StringBuilder();

        foreach (string part in parts)
        {
            sbCol
                .Append(part.Substring(0, 1).ToUpper())
                .Append(part.Substring(1).ToLower());
        }

        var camelCaseDbCol = sbCol.ToString();

        p = classType.GetProperty(camelCaseDbCol);

        if (p != null)
            return p;

        return null;
    }

    public static PropertyInfo? GetModelPropertyForDbColumn(Type classType, string dbCol, Dictionary<string, (List<DbNameAttribute>? dbColumnNames, DataTableColumnAttribute? dtColumnName)> customColumnNames)
    {
        var p = classType.GetProperty(dbCol);

        if (p != null)
            return p;

        p = classType
            .GetProperties()
            .FirstOrDefault(x => PropertyMatches(x, dbCol, customColumnNames));

        if (p != null)
            return p;

        var lCol = dbCol.ToLower();

        p = classType.GetProperty(lCol);

        if (p != null)
            return p;

        string[] parts = lCol.Split('_', StringSplitOptions.RemoveEmptyEntries);
        StringBuilder sbCol = new StringBuilder();

        foreach (string part in parts)
        {
            sbCol
                .Append(part.Substring(0, 1).ToUpper())
                .Append(part.Substring(1).ToLower());
        }

        var camelCaseDbCol = sbCol.ToString();

        p = classType.GetProperty(camelCaseDbCol);

        if (p != null)
            return p;

        return null;
    }

    private static bool PropertyMatches(
        PropertyInfo p,
        string dbCol,
        Dictionary<string, List<DbNameAttribute>> customColumnNames)
    {
        if (customColumnNames.TryGetValue(p.Name, out var customColNames))
        {
            if (customColNames != null
                && customColNames.Any(x => x.DbColumn != null && x.DbColumn.Equals(dbCol, StringComparison.OrdinalIgnoreCase)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool PropertyMatches(
        PropertyInfo p,
        string dbCol,
        Dictionary<string, (List<DbNameAttribute>? dbColumnNames, DataTableColumnAttribute? dtColumnName)> customColumnNames)
    {
        if (customColumnNames.TryGetValue(p.Name, out var customColNames))
        {
            if (customColNames.dtColumnName != null
                && customColNames.dtColumnName.ColumnName.Equals(dbCol, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            if (customColNames.dbColumnNames != null
                && customColNames.dbColumnNames.Any(x => x.DbColumn != null && x.DbColumn.Equals(dbCol, StringComparison.OrdinalIgnoreCase)))
            {
                return true;
            }
        }

        return false;
    }
}
