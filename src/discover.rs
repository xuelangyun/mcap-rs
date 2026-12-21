use std::{collections::HashSet,path::{Path,PathBuf}};
const DATA_ORIGINAL:&str="data_original";
const FAIL_DATA:&str="fail_data";
const CUSTOM:&str="custom";
#[derive(Clone,Debug,PartialEq,Eq)]
pub struct ScanTarget{pub path:PathBuf,pub source_bucket:String}

/// Match Go's filepath.Abs + filepath.Clean without resolving symlinks.
/// Resolving a symlink changes parent-directory schedule lookup and the
/// displayed/recorded path, so scan paths must retain their lexical identity.
pub fn absolute_clean(path: &Path) -> anyhow::Result<PathBuf> {
    let source = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut cleaned = PathBuf::new();
    for component in source.components() {
        match component {
            std::path::Component::Prefix(prefix) => cleaned.push(prefix.as_os_str()),
            std::path::Component::RootDir => cleaned.push(component.as_os_str()),
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                if cleaned.file_name().is_some() {
                    cleaned.pop();
                } else if !cleaned.has_root() {
                    cleaned.push("..");
                }
            }
            std::path::Component::Normal(part) => cleaned.push(part),
        }
    }
    Ok(cleaned)
}


/// Expand the same directory selections supported by the Go scanner.
pub fn discover_scan_targets(paths:&[PathBuf],auto_include_fail:bool)->anyhow::Result<Vec<ScanTarget>>{
 let mut targets=Vec::with_capacity(paths.len().saturating_mul(2));
 let mut seen=HashSet::with_capacity(paths.len().saturating_mul(2));
 let mut add=|path:PathBuf,bucket:&str|->anyhow::Result<()>{
  let clean = absolute_clean(&path)?;
  if !clean.is_dir(){anyhow::bail!("指定路径不是目录: {}",clean.display());}
  if seen.insert(comparison_key(&clean)){targets.push(ScanTarget{path:clean,source_bucket:bucket.to_string()});}
  Ok(())
 };
 for raw in paths{
  let path=absolute_clean(raw).map_err(|error|anyhow::anyhow!("访问路径失败 {}: {error}",raw.display()))?;
  if !path.is_dir(){anyhow::bail!("指定路径不是目录: {}",path.display());}
  // Match Go DiscoverScanTargets: validate the path first, then ignore yujian segments.
  if has_ignored_path_segment(&path) { continue; }
  let data_original=path.join(DATA_ORIGINAL);
  let fail_data=path.join(FAIL_DATA);
  let has_original=data_original.is_dir();
  let has_fail=fail_data.is_dir();
  if has_original||has_fail{
   if has_original{add(data_original,DATA_ORIGINAL)?;}
   if has_fail&&(auto_include_fail||!has_original){add(fail_data,FAIL_DATA)?;}
   continue;
  }
  let base=file_name(&path);
  let parent=path.parent().unwrap_or(Path::new(""));
  let parent_base=file_name(parent);
  let grand_parent=parent.parent().unwrap_or(Path::new(""));
  let grand_parent_base=file_name(grand_parent);
  if eq(&base,DATA_ORIGINAL){
   add(path.clone(),DATA_ORIGINAL)?;
   let sibling=parent.join(FAIL_DATA);
   if auto_include_fail&&sibling.is_dir(){add(sibling,FAIL_DATA)?;}
  }else if eq(&base,FAIL_DATA){
   add(path,FAIL_DATA)?;
  }else if eq(&parent_base,DATA_ORIGINAL){
   add(path.clone(),DATA_ORIGINAL)?;
   let sibling_task=grand_parent.join(FAIL_DATA).join(&base);
   if auto_include_fail&&sibling_task.is_dir(){add(sibling_task,FAIL_DATA)?;}
  }else if eq(&parent_base,FAIL_DATA)||eq(&grand_parent_base,FAIL_DATA){
   add(path.clone(),FAIL_DATA)?;
  }else if eq(&grand_parent_base,DATA_ORIGINAL){
   add(path.clone(),DATA_ORIGINAL)?;
   let sibling_item=grand_parent.parent().unwrap_or(Path::new("")).join(FAIL_DATA).join(parent_base).join(base);
   if auto_include_fail&&sibling_item.is_dir(){add(sibling_item,FAIL_DATA)?;}
  }else{add(path.clone(),infer_bucket(&path))?;}
 }
 drop(add);
 Ok(targets)
}
fn infer_bucket(path:&Path)->&'static str{
 for component in path.components(){let value=component.as_os_str().to_string_lossy();if eq(&value,FAIL_DATA){return FAIL_DATA;}if eq(&value,DATA_ORIGINAL){return DATA_ORIGINAL;}}
 CUSTOM
}
fn is_ignored_dir_name(name:&str)->bool{name.trim().eq_ignore_ascii_case("yujian")}
fn has_ignored_path_segment(path:&Path)->bool{path.components().any(|part|is_ignored_dir_name(&part.as_os_str().to_string_lossy()))}
fn comparison_key(path:&Path)->String{let value=path.to_string_lossy().into_owned();if cfg!(windows){value.to_lowercase()}else{value}}
fn file_name(path:&Path)->String{path.file_name().unwrap_or_default().to_string_lossy().into_owned()}
fn eq(left:&str,right:&str)->bool{left.eq_ignore_ascii_case(right)}
#[cfg(test)]
mod tests{
 use super::*;
 fn temp_root()->PathBuf{std::env::temp_dir().join(format!("mcap-rs-discover-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()))}
 #[test] fn selecting_parent_links_data_original_and_fail_data(){
  let root=temp_root();std::fs::create_dir_all(root.join(DATA_ORIGINAL)).unwrap();std::fs::create_dir_all(root.join(FAIL_DATA)).unwrap();
  let found=discover_scan_targets(&[root.clone()],true).unwrap();assert_eq!(found.len(),2);assert_eq!(found[0].source_bucket,DATA_ORIGINAL);assert_eq!(found[1].source_bucket,FAIL_DATA);
  let without=discover_scan_targets(&[root.clone()],false).unwrap();assert_eq!(without.len(),1);assert_eq!(without[0].source_bucket,DATA_ORIGINAL);let _=std::fs::remove_dir_all(root);
 }
 #[test] fn selecting_original_task_links_matching_fail_task(){
  let root=temp_root();let task="PRT-544_site_001_op02";let original=root.join(DATA_ORIGINAL).join(task);let failed=root.join(FAIL_DATA).join(task);
  std::fs::create_dir_all(&original).unwrap();std::fs::create_dir_all(&failed).unwrap();let found=discover_scan_targets(&[original],true).unwrap();
  assert_eq!(found.len(),2);assert_eq!(found[0].source_bucket,DATA_ORIGINAL);assert_eq!(found[1].source_bucket,FAIL_DATA);let _=std::fs::remove_dir_all(root);
 }
 #[test] fn selecting_nested_original_item_links_matching_fail_item(){
  let root=temp_root();let item=root.join(DATA_ORIGINAL).join("group-a").join("item-1");let fail_item=root.join(FAIL_DATA).join("group-a").join("item-1");
  std::fs::create_dir_all(&item).unwrap();std::fs::create_dir_all(&fail_item).unwrap();let found=discover_scan_targets(&[item],true).unwrap();
  assert_eq!(found.len(),2);assert_eq!(found[1].path,fail_item.canonicalize().unwrap());let _=std::fs::remove_dir_all(root);
 }
 #[cfg(unix)]
 #[test] fn scan_target_keeps_symlink_alias_instead_of_canonical_path(){
  use std::os::unix::fs::symlink;
  let root=temp_root();let real=root.join("real-store");let alias=root.join(DATA_ORIGINAL);
  std::fs::create_dir_all(real.join(DATA_ORIGINAL)).unwrap();
  symlink(&real.join(DATA_ORIGINAL),&alias).unwrap();
  let found=discover_scan_targets(&[alias.clone()],false).unwrap();
  assert_eq!(found.len(),1);
  assert_eq!(found[0].path,absolute_clean(&alias).unwrap());
  assert_ne!(found[0].path,alias.canonicalize().unwrap());
  let _=std::fs::remove_dir_all(root);
 }
 #[test] fn custom_and_fail_paths_keep_their_source_bucket(){
  let root=temp_root();let custom=root.join("other");let fail=root.join(FAIL_DATA).join("group");std::fs::create_dir_all(&custom).unwrap();std::fs::create_dir_all(&fail).unwrap();
  let found=discover_scan_targets(&[custom,fail],true).unwrap();assert_eq!(found[0].source_bucket,CUSTOM);assert_eq!(found[1].source_bucket,FAIL_DATA);let _=std::fs::remove_dir_all(root);
 }
}
