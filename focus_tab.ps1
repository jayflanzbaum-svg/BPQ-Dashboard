# focus_tab.ps1 -TabName NAME
#
# Used by live_console.py (the header links). Selects the Windows Terminal tab
# whose title is NAME, in whichever terminal window holds it, using Windows UI
# Automation, so it keeps working when the tab order changes (a restart
# reopens tabs in a different order, and a crashed app leaves an extra
# "NAME - ERROR" tab behind). Prints "ok <window handle> <tab name>" and exits
# 0, or prints "notfound" and exits 1. It only switches tabs: it never types
# into a terminal and never starts or stops anything.
#
# An exact title match wins; if none, a title that starts with "NAME -" (a
# tab showing "MESHCORE - ERROR" for NAME = MESHCORE). With several matches
# the last tab (the newest) is used.
param([Parameter(Mandatory = $true)][string]$TabName)

Add-Type -AssemblyName UIAutomationClient, UIAutomationTypes
$AE = [System.Windows.Automation.AutomationElement]
$scopeChildren = [System.Windows.Automation.TreeScope]::Children
$scopeDesc = [System.Windows.Automation.TreeScope]::Descendants

$winCond = New-Object System.Windows.Automation.PropertyCondition($AE::ClassNameProperty, 'CASCADIA_HOSTING_WINDOW_CLASS')
$tabCond = New-Object System.Windows.Automation.PropertyCondition($AE::ControlTypeProperty, [System.Windows.Automation.ControlType]::TabItem)

$exact = $null
$prefix = $null
foreach ($w in $AE::RootElement.FindAll($scopeChildren, $winCond)) {
    foreach ($t in $w.FindAll($scopeDesc, $tabCond)) {
        $name = $t.Current.Name
        if ($name -ieq $TabName) { $exact = @($w, $t) }
        elseif ($name.StartsWith($TabName + ' -', [System.StringComparison]::OrdinalIgnoreCase)) { $prefix = @($w, $t) }
    }
}
$hit = if ($exact) { $exact } else { $prefix }
if (-not $hit) { 'notfound'; exit 1 }

$hit[1].GetCurrentPattern([System.Windows.Automation.SelectionItemPattern]::Pattern).Select()
'ok ' + $hit[0].Current.NativeWindowHandle + ' ' + $hit[1].Current.Name
