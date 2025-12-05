{% macro str_to_date(run_date, date_format='%Y-%m-%d') %}
    {#
        Macro to convert a datestring to DATE type.

        Args:
            run_date (str): The run date string.
            date_format (str): Default is '%Y-%m-%d'

        Returns:
            A DATE value.
    #}
    cast(strptime('{{ run_date }}', '{{ date_format }}') as date)
{% endmacro %}
