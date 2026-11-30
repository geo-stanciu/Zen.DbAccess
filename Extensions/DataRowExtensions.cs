using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Threading.Tasks;
using Zen.DbAccess.Attributes;
using Zen.DbAccess.DatabaseSpeciffic;
using Zen.DbAccess.Helpers;
using Zen.DbAccess.Models;
using Zen.DbAccess.Utils;

namespace Zen.DbAccess.Extensions;

public static class DataRowExtensions
{
    public static T ToModel<T>(this DataRow row, ref Dictionary<string, PropertyInfo>? properties, ref bool propertiesAlreadyDetermined)
    {
        Type classType = typeof(T);
        T? rez = (T?)Activator.CreateInstance(classType);

        if (row == null)
            throw new NullReferenceException(nameof(rez));

        if (properties == null)
            properties = new Dictionary<string, PropertyInfo>();

        var customColumnNames = classType
            .GetProperties()
            .Select(x => new {
                x.Name,
                DbNameAttributes = x.GetCustomAttributes<DbNameAttribute>()?.ToList(),
                DTColumnAttribute = x.GetCustomAttribute<DataTableColumnAttribute>()
            })
            .Where(x => (x.DbNameAttributes != null && x.DbNameAttributes.Count > 0) || x.DTColumnAttribute != null)
            .ToDictionary(x => x.Name, y => (y.DbNameAttributes, y.DTColumnAttribute));

        for (int i = 0; i < row.Table.Columns.Count; i++)
        {
            string colName = row.Table.Columns[i].ColumnName;
            PropertyInfo? p = null;

            if (propertiesAlreadyDetermined)
            {
                if (!properties.TryGetValue(colName, out p))
                    continue;
            }
            else
            {
                p = ColumnNameMapUtils.GetModelPropertyForDbColumn(classType, colName, customColumnNames);

                if (p == null)
                    continue;

                properties[colName] = p;
            }

            object val = row[i];

            PropertyMapHelper.SetPropertyValue<T>(rez, p, val);
        }

        return rez!;
    }
}
