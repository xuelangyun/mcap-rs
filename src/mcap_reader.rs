use mcap::io::MessageReader;
use serde::Serialize;
use std::{collections::BTreeMap,fs::File,io::BufReader,path::Path};
#[derive(Clone,Debug,Serialize)] #[serde(rename_all="camelCase")] pub struct TopicDuration{pub channel_id:u16,pub topic:String,pub schema_name:String,pub first_frame_ns:u64,pub end_frame_ns:u64,pub duration_ns:u64,pub frame_count:u64}
#[derive(Default)] struct Range{min:u64,max:u64,count:u64}
pub struct FileStats{pub global_duration_ns:u64,pub video_topics:Vec<TopicDuration>}
pub fn inspect(p:&Path)->anyhow::Result<FileStats>{let file=BufReader::with_capacity(1024*1024,File::open(p)?);let mut ranges:BTreeMap<(u16,String),(String,Range)>=BTreeMap::new();let(mut min,mut max,mut total)=(u64::MAX,0u64,0u64);
 for msg in MessageReader::new(file){let m=msg?;total+=1;min=min.min(m.log_time);max=max.max(m.log_time);let topic=m.channel.topic.clone();let schema=m.channel.schema.as_ref().map(|s|s.name.clone()).unwrap_or_default();if !is_video(&topic,&schema){continue}let e=ranges.entry((m.channel.id,topic)).or_insert_with(||(schema,Range{min:u64::MAX,max:0,count:0}));e.1.min=e.1.min.min(m.log_time);e.1.max=e.1.max.max(m.log_time);e.1.count+=1;}
 let video_topics=ranges.into_iter().map(|((channel_id,topic),(schema_name,r))|TopicDuration{channel_id,topic,schema_name,first_frame_ns:r.min,end_frame_ns:r.max,duration_ns:r.max.saturating_sub(r.min),frame_count:r.count}).collect();Ok(FileStats{global_duration_ns:if total==0{0}else{max.saturating_sub(min)},video_topics})}
fn is_video(t:&str,s:&str)->bool{let t=t.to_ascii_lowercase();let s=s.to_ascii_lowercase();s.contains("image")||t.contains("/image")||t.contains("/video")||t.contains("/camera")||t.contains("image_raw")}
