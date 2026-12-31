param(
    [string]$BaseUrl = 'http://127.0.0.1:8089',
    [string]$Username = 'admin',
    [string]$Password = $env:SUPERSET_PASSWORD
)
$ErrorActionPreference = 'Stop'
if (-not $Password) { throw 'Set SUPERSET_PASSWORD in your PowerShell session before running.' }
$base = $BaseUrl.TrimEnd('/')
$session = New-Object Microsoft.PowerShell.Commands.WebRequestSession
function Json($value) { ConvertTo-Json -InputObject $value -Depth 50 -Compress }
$login = Invoke-RestMethod -Uri "$base/api/v1/security/login" -Method Post -ContentType 'application/json' -Body (Json @{username=$Username;password=$Password;provider='db'}) -WebSession $session
$headers = @{Authorization="Bearer $($login.access_token)";Referer="$base/"}
$headers['X-CSRFToken'] = (Invoke-RestMethod "$base/api/v1/security/csrf_token/" -Headers $headers -WebSession $session).result
function Api([string]$Method,[string]$Path,$Body=$null) {
    $args = @{Uri="$base/api/v1/$Path";Method=$Method;Headers=$headers;WebSession=$session;TimeoutSec=60}
    if ($null -ne $Body) { $args.ContentType='application/json; charset=utf-8'; $args.Body=[Text.Encoding]::UTF8.GetBytes((Json $Body)) }
    Invoke-RestMethod @args
}

$database = (Api GET 'database/').result | Where-Object database_name -eq 'Lakehouse' | Select-Object -First 1
if (-not $database) { throw 'Lakehouse database not found.' }
$datasetIds = @{}
$existing = (Api GET 'dataset/?q=(page_size:100)').result
foreach($table in @('visits_daily','sales_daily','promo_effect')) {
    $ds = $existing | Where-Object { $_.table_name -eq $table -and $_.schema -eq 'gold' -and $_.database.id -eq $database.id } | Select-Object -First 1
    if (-not $ds) {
        $ds = Api POST 'dataset/' @{database=$database.id;catalog='delta';schema='gold';table_name=$table}
    }
    $datasetIds[$table] = [int]$ds.id
    Write-Host "Dataset $table = $($ds.id)"
}
$title='Retail Lakehouse | Gold - 07/2016'
$slug='retail-gold-2016-07'
$dashboard=(Api GET 'dashboard/?q=(page_size:100)').result | Where-Object slug -eq $slug | Select-Object -First 1
if (-not $dashboard) { $dashboard=Api POST 'dashboard/' @{dashboard_title=$title;slug=$slug;published=$false} }
$dashboardId=[int]$dashboard.id

function Metric([string]$label,[string]$expression,[string]$key) {
    @{expressionType='SQL';sqlExpression=$expression;label=$label;hasCustomLabel=$true;optionName="metric_$key"}
}
$receipts=Metric 'Số hóa đơn' 'SUM(visits)' 'receipts'
$net=Metric 'Lượng bán ròng' 'SUM(net_units)' 'net'
$returned=Metric 'Lượng hàng trả lại' 'SUM(returned_units)' 'returned'
$uplift=Metric 'Chênh lệch lượng bán TB' 'AVG(promo_uplift_pct) / 100.0' 'uplift'
$upliftPct=Metric 'Uplift TB (%)' 'AVG(promo_uplift_pct)' 'uplift_pct'
$matched=Metric 'Cặp so sánh được' 'COUNT(promo_uplift_pct)' 'matched'
$promoObs=Metric 'Quan sát có KM' 'SUM(promo_observations)' 'promo_obs'
$nonPromoObs=Metric 'Quan sát không KM' 'SUM(nonpromo_observations)' 'nonpromo_obs'

$specs=@(
    @{key='RECEIPTS';name='Số hóa đơn';dataset='visits_daily';viz='big_number_total';metrics=@($receipts);subheader='Lượng khách ước tính';fmt=',.0f';description='Số hóa đơn dùng làm proxy cho lượng khách, không phải lượt người ra vào.'},
    @{key='NET';name='Lượng bán ròng';dataset='sales_daily';viz='big_number_total';metrics=@($net);subheader='Đơn vị bán sau khi trừ hàng trả';fmt=',.0f';description='Tổng unit_sales, không phải doanh thu.'},
    @{key='RETURNS';name='Lượng hàng trả lại';dataset='sales_daily';viz='big_number_total';metrics=@($returned);subheader='Trị tuyệt đối của lượng bán âm';fmt=',.2f';description='Số lượng trả lại, có thể là số thập phân.'},
    @{key='UPLIFT';name='Chênh lệch khuyến mãi';dataset='promo_effect';viz='big_number_total';metrics=@($uplift);subheader='TB cặp cửa hàng - mặt hàng đủ điều kiện';fmt='.1%';description='Trung bình bằng nhau theo cặp đủ điều kiện. Không phải tác động nhân quả.'},
    @{key='VISIT_TREND';name='Lượng khách theo ngày';dataset='visits_daily';viz='echarts_timeseries_line';metrics=@($receipts);axis='date';limit=31;fmt=',.0f';description='Xu hướng số hóa đơn hằng ngày trong tháng 07/2016.'},
    @{key='SALE_TREND';name='Lượng bán ròng theo ngày';dataset='sales_daily';viz='echarts_timeseries_line';metrics=@($net);axis='date';limit=31;fmt=',.0f';description='Tổng lượng bán ròng theo ngày.'},
    @{key='STORES';name='10 cửa hàng có nhiều hóa đơn nhất';dataset='visits_daily';viz='echarts_timeseries_bar';metrics=@($receipts);axis='store_nbr';limit=10;fmt=',.0f';description='Xếp hạng cửa hàng theo hóa đơn, không theo doanh thu.'},
    @{key='FAMILIES';name='10 nhóm hàng bán nhiều nhất';dataset='sales_daily';viz='echarts_timeseries_bar';metrics=@($net);axis='family';limit=10;fmt=',.0f';description='Nhóm hàng theo lượng bán ròng.'},
    @{key='PROMO';name='Chênh lệch khuyến mãi theo nhóm hàng';dataset='promo_effect';viz='echarts_timeseries_bar';metrics=@($upliftPct);axis='family';limit=33;fmt=',.1f';description='Trung bình phần trăm uplift của cặp đủ điều kiện trong từng family; không phải tác động nhân quả.'},
    @{key='PROMO_TABLE';name='Chi tiết mẫu so sánh khuyến mãi';dataset='promo_effect';viz='table';metrics=@($matched,$promoObs,$nonPromoObs,$upliftPct);axis='family';limit=100;description='Số cặp đủ điều kiện, số quan sát có/không khuyến mãi và uplift trung bình theo family.'}
)
$all=(Api GET 'chart/?q=(page_size:100)').result
$charts=@{}
foreach($spec in $specs) {
    $dsId=$datasetIds[$spec.dataset]
    $name="07/2016 | $($spec.name)"
    $f=@{expressionType='SIMPLE';clause='WHERE';subject='month';operator='IN';comparator=@('2016-07');filterOptionName='filter_month';isExtra=$false}
    $p=@{datasource="${dsId}__table";viz_type=$spec.viz;adhoc_filters=@($f);time_range='No filter';row_limit=10000;show_legend=$false;color_scheme='supersetColors'}
    $columns=@();$ordering=@();$limit=10000
    if ($spec.viz -eq 'big_number_total') {
        $p.metric=$spec.metrics[0];$p.y_axis_format=$spec.fmt;$p.subheader=$spec.subheader
        $p.header_font_size=0.35;$p.subheader_font_size=0.125
    } else {
        $columns=@($spec.axis);$limit=$spec.limit
        $p.metrics=$spec.metrics;$p.row_limit=$limit;$p.order_desc=$true
        if ($spec.viz -eq 'table') {
            $p.groupby=@($spec.axis);$p.query_mode='aggregate';$p.page_length=12;$p.include_search=$true;$p.show_cell_bars=$false
            $p.column_config=@{'Uplift TB (%)'=@{d3NumberFormat=',.2f'};'Cặp so sánh được'=@{d3NumberFormat=',.0f'};'Quan sát có KM'=@{d3NumberFormat=',.0f'};'Quan sát không KM'=@{d3NumberFormat=',.0f'}}
        } else {
            $p.x_axis=$spec.axis;$p.groupby=@();$p.y_axis_format=$spec.fmt
            $p.rich_tooltip=$true;$p.show_value=$false;$p.legendOrientation='top'
            $p.x_axis_title=if($spec.axis -eq 'date'){'Ngày'}elseif($spec.axis -eq 'family'){'Nhóm hàng'}else{'Mã cửa hàng'}
            $p.y_axis_title=if($spec.key -eq 'PROMO'){'Uplift trung bình (%)'}elseif($spec.dataset -eq 'visits_daily'){'Số hóa đơn'}else{'Đơn vị bán ròng'}
            $p.x_axis_sort_asc=($spec.axis -eq 'date')
            $p.x_axis_time_format='%d/%m';$p.x_axis_label_rotation=if($spec.axis -eq 'family'){45}else{0}
            $p.seriesType=if($spec.viz -eq 'echarts_timeseries_line'){'line'}else{'bar'}
            if($spec.viz -eq 'echarts_timeseries_bar'){$p.orientation=if($spec.axis -eq 'family'){'horizontal'}else{'vertical'}}
            if($spec.axis -eq 'date'){$p.time_grain_sqla='P1D';$p.granularity_sqla='date';$p.x_axis_sort='x_axis'}
            else {$p.x_axis_sort=$spec.metrics[0].label;$p.x_axis_sort_series=$spec.metrics[0].label;$p.timeseries_limit_metric=$spec.metrics[0]}
        }
        if ($spec.axis -eq 'date') { $ordering += ,@($spec.axis,$true) } else { $ordering += ,@($spec.metrics[0],$false) }
    }
    $query=@{columns=$columns;metrics=$spec.metrics;filters=@(@{col='month';op='IN';val=@('2016-07')});time_range='No filter';is_timeseries=$false;row_limit=$limit;orderby=$ordering;order_desc=$true}
    $ctx=@{datasource=@{id=$dsId;type='table'};force=$false;queries=@($query);form_data=$p;result_format='json';result_type='full'}
    $check=Api POST 'chart/data' $ctx
    if ($check.result[0].status -ne 'success' -or $check.result[0].rowcount -le 0) { throw "Chart data failed for $name : $(Json $check.result[0])" }
    $existingChart=$all | Where-Object slice_name -eq $name | Select-Object -First 1
    $payload=@{slice_name=$name;datasource_id=$dsId;datasource_type='table';viz_type=$spec.viz;description=$spec.description;params=(Json $p);query_context=(Json $ctx);dashboards=@($dashboardId)}
    if($existingChart){$saved=Api PUT "chart/$($existingChart.id)" $payload;$chartId=[int]$existingChart.id}
    else{$saved=Api POST 'chart/' $payload;$chartId=[int]$saved.id}
    $detail=(Api GET "chart/$chartId").result
    $charts[$spec.key]=@{id=$chartId;name=$name;uuid=$detail.uuid;dataset=$spec.dataset}
    Write-Host "Chart $chartId | $($spec.key) | rows=$($check.result[0].rowcount)"
    if($spec.viz -eq 'big_number_total'){Write-Host (Json $check.result[0].data)}
}
# Superset dashboard position JSON (12-column grid).
$pos=[ordered]@{
    DASHBOARD_VERSION_KEY='v2'
    ROOT_ID=@{id='ROOT_ID';type='ROOT';children=@('GRID_ID')}
    GRID_ID=@{id='GRID_ID';type='GRID';children=@();parents=@('ROOT_ID')}
    HEADER_ID=@{id='HEADER_ID';type='HEADER';meta=@{text=$title}}
}
function Add-Row([string]$id,[array]$keys,[int]$height) {
    $row="ROW-$id";$children=@()
    $width=[int](12/$keys.Count)
    foreach($key in $keys){
        $c=$charts[$key];$node="CHART-$($c.id)";$children+=@($node)
        $meta=@{chartId=$c.id;sliceName=$c.name;width=$width;height=$height}
        if($c.uuid){$meta.uuid=$c.uuid}
        $pos[$node]=@{id=$node;type='CHART';children=@();parents=@('ROOT_ID','GRID_ID',$row);meta=$meta}
    }
    $pos[$row]=@{id=$row;type='ROW';children=$children;parents=@('ROOT_ID','GRID_ID');meta=@{background='BACKGROUND_TRANSPARENT'}}
    $pos['GRID_ID'].children+=@($row)
}
Add-Row 'KPIS' @('RECEIPTS','NET','RETURNS','UPLIFT') 19
Add-Row 'TRENDS' @('VISIT_TREND','SALE_TREND') 45
Add-Row 'RANKINGS' @('STORES','FAMILIES') 48
Add-Row 'PROMOTION' @('PROMO','PROMO_TABLE') 64
$row='ROW-NOTES';$note='MARKDOWN-NOTES'
$pos[$row]=@{id=$row;type='ROW';children=@($note);parents=@('ROOT_ID','GRID_ID');meta=@{background='BACKGROUND_TRANSPARENT'}}
$pos[$note]=@{id=$note;type='MARKDOWN';children=@();parents=@('ROOT_ID','GRID_ID',$row);meta=@{width=12;height=12;code='**Phạm vi:** 07/2016. Hóa đơn là đại diện cho lượng khách. Lượng bán là số lượng, không phải doanh thu. Chênh lệch khuyến mãi là thống kê quan sát. Dashboard sẽ bổ sung dự báo và nhân sự khi các bảng của nhóm sẵn sàng.'}}
$pos['GRID_ID'].children+=@($row)
$chartIds=@($charts.Values|ForEach-Object {[int]$_.id})
$familyCharts=@($charts.Values|Where-Object {$_.dataset -ne 'visits_daily'}|ForEach-Object {[int]$_.id})
$excluded=@($charts.Values|Where-Object {$_.dataset -eq 'visits_daily'}|ForEach-Object {[int]$_.id})
function Native-Filter([string]$id,[string]$name,[int]$dataset,[string]$column,[array]$incl,[array]$excl) {
    @{id=$id;name=$name;filterType='filter_select';targets=@(@{datasetId=$dataset;column=@{name=$column}});defaultDataMask=@{extraFormData=@{};filterState=@{};ownState=@{}};controlValues=@{enableEmptyFilter=$true;defaultToFirstItem=$false;multiSelect=$true;searchAllOptions=$true;inverseSelection=$false};scope=@{rootPath=@('ROOT_ID');excluded=$excl};cascadeParentIds=@();type='NATIVE_FILTER';description='';chartsInScope=$incl;tabsInScope=@()}
}
$filters=@((Native-Filter 'NATIVE_FILTER-STORE' 'Cửa hàng' $datasetIds['visits_daily'] 'store_nbr' $chartIds @()),(Native-Filter 'NATIVE_FILTER-CITY' 'Thành phố' $datasetIds['visits_daily'] 'city' $chartIds @()),(Native-Filter 'NATIVE_FILTER-FAMILY' 'Nhóm sản phẩm' $datasetIds['sales_daily'] 'family' $familyCharts $excluded))
$meta=@{native_filter_configuration=$filters;chart_configuration=@{};global_chart_configuration=@{scope=@{rootPath=@('ROOT_ID');excluded=@()};chartsInScope=$chartIds};color_scheme='supersetColors';refresh_frequency=0;timed_refresh_immune_slices=@();expanded_slices=@{};label_colors=@{};shared_label_colors=@();color_scheme_domain=@();cross_filters_enabled=$true}
$null=Api PUT "dashboard/$dashboardId" @{dashboard_title=$title;slug=$slug;published=$true;position_json=(Json $pos);json_metadata=(Json $meta)}
$verify=(Api GET "dashboard/$dashboardId").result
Write-Host "Dashboard $dashboardId published: $($verify.published)"
Write-Host "$base/superset/dashboard/$slug/"
