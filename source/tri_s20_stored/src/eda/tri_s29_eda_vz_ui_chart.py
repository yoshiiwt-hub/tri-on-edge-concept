# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
#################### FIX NOTE (2026.08.09  IWATA,Y.) ##########
# tri_s21_eda_viz_interact 経由での実行時、以下の既存バグを確認・修正した：
#  ①gen_interact_linechart() 内 def_button(): y_min_/y_max_ 計算で
#    d_df['_idx'][[y_+'_ss']]（二重角括弧=DataFrame）に .min()/.max() をかけていたため、
#    int()変換でSeriesを渡すことになりTypeErrorになっていた。d_df['_idx'][y_+'_ss']
#    （単一角括弧=Series）に修正（AnalyzeFunctionsVZ_DT.py で見つけた同系統のバグと同じパターン）。
#  ②def_plot_const()・gen_interact_scatter() 内 def_step()・gen_interact_dist() で、
#    値や列名を文字列として埋め込んだ df.query() を使っていたため、WVID が文字列
#    （例: ファイル名由来の seg_id "2026-09-17-200000"）の時や、列名に記号を含む時に
#    SyntaxError になっていた。比較式での抽出（df[df[col] == v]）に修正（2026.11.12）。
#  ③gen_interact_scatter() 内 def_trace(): マウスを重ねた時の値の文字を、データ型
#    （dtype != 'object'）で数値か文字かを判定していたため、pandas 3（文字列の列の型が str）
#    では質的変数を数値として整形しようとして ValueError になっていた。
#    col_def の質的変数の一覧（l_col_ql）に入っているかで判定するように修正（2026.11.28）。
################################################################
"""
########################################
# EDA Visualization Library [Interactive]（旧 AnalyzeFunctionsVZ_UI）
# Ver: 01.k.20261215    By: IWATA,Y.'s Agent AI
# Mod: 簡易ホバー（hover: simple）を、1行目にインデックス、2行目に値（x・y など）の2行にした（4つのグラフでそろえる）
# Ver: 01.j.20261214    By: IWATA,Y.'s Agent AI
# Mod: ファイル名を tri_s29_eda_vz_ui から tri_s29_eda_vz_ui_chart に変更。データが多いときの高速化:
#      d_cfg_ の hover（full / simple。simple はインデックスと x・y の値だけをホバー表示）・
#      dist_points（all / outliers / none）・slider_transition_ms を追加。開いた直後は最初のボタンのトレースだけを表示。
#      散布図の点の色をカテゴリの番号とカラースケールで渡す。波形は WVID ごとに1回だけ切り出し、
#      同じ変数・カテゴリの値の波形を1つのトレースにまとめる。ホバー用の文字列をまとめて作る
# Ver: 01.i.20261214    By: IWATA,Y.'s Agent AI
# Mod: gen_interact_layered_wave：ql_to_v_cl から None・空文字・カテゴリに無い列を除いて使う。カテゴリが0列なら理由付きで止める
#      gen_interact_linechart / gen_interact_layered_wave：線の描き方を markers+lines から lines（点なし）に変更
# Ver: 01.h.20261130    By: IWATA,Y.'s Agent AI
# Mod: col_def の role の語を numeric / categorical に変更（旧 numetory / category）（単体テストとコメントのみ。動作は変えない）
########################################
散布図・分布・折れ線・波形の重ね描きを、対話的なグラフ（Plotly）で作る可視化の本体

主要関数:
gen_interact_scatter       # 散布図（変数の関係）を作る。
gen_interact_dist          # 箱ひげ図・分布を作る。
gen_interact_linechart     # 折れ線（時系列・値の順の傾向）を作る。
gen_interact_layered_wave  # 波形の重ね描きを作る（列 WVID / WVPT を使う）。

位置づけ: tri_s21_eda_viz_ui_report から呼ばれる。既存の可視化ライブラリ（AnalyzeFunctionsVZ_UI）を Stored 領域に取り込んだもの。
設計意図: グラフ（Figure）を返すだけにし、保存するか・その場で表示するかは呼び出し側が決められるようにする。
d_cfg_ のキー: title（必須）/ hover（full=今までの詳しいホバー、simple=インデックスと x・y の値だけ。省略時 full）/
  dist_points（箱ひげ・分布の点: all / outliers / none。省略時 all）/ slider_transition_ms（スライダー切替のアニメーション。省略時 350）/
  ql_to_v_cl（波形の重ね描きで使うカテゴリの列）
前提・制約: 波形の重ね描きは列名 WVID（波形 ID）/ WVPT（波形内の位置）を前提とする（呼び出し側で seg_id / seg_ind から変換する）。取り込み時に見つけた不具合の修正内容は、冒頭の FIX NOTE を参照。
"""
#################### IMPORT LIBRARY ##########
import datetime as dt   #時間、時刻
import itertools as itr #組み合わせ
import numpy as np
np.set_printoptions(precision=3, suppress=True)
np.set_printoptions(threshold=20)
np.set_printoptions(edgeitems=5)
import os
import pandas as pd
pd.options.display.precision    = 3
pd.options.display.float_format = '{:.3f}'.format
pd.options.display.max_rows     = None ##32
pd.options.display.max_columns  = None ##16
pd.options.display.show_dimensions = True
import plotly
import plotly.express       as px
import plotly.graph_objects as go
from   sklearn import preprocessing as pp
########################################

############### 共通の設定・部品 ###############
DIST_POINTS = {'all': 'all', 'outliers': 'outliers', 'none': False}

def _get_opts(d_cfg_):
    """d_cfg_ から hover / dist_points / slider_transition_ms を読む（検証は呼び出し側 tri_s21_eda_viz_ui_report で行う）"""
    hover_    = d_cfg_.get('hover', 'full')
    points_   = DIST_POINTS[d_cfg_.get('dist_points', 'all')]
    trans_ms_ = int(d_cfg_.get('slider_transition_ms', 350))
    return hover_, points_, trans_ms_
##:def

def _discrete_colorscale(colors_):
    """カテゴリの番号 0..n-1 が、colors_[0..n-1] の色にそのままなるカラースケール（cmin=0, cmax=n-1 で使う）"""
    n_ = len(colors_)
    if (n_ <= 1): return [[0.0, colors_[0]], [1.0, colors_[0]]]
    return [[i / (n_ - 1), c] for i, c in enumerate(colors_)]
##:def

def _set_visible(l_traces_, l_vis_):
    """開いた直後に描くトレースを、最初のボタンの状態に合わせる（全トレースを一度に描かない）"""
    for t_, v_ in zip(l_traces_, l_vis_): t_.visible = bool(v_)
    return None
##:def
########################################

############### プロットの構成を定義 ############
## v01c.20230613
def def_plot_const(df, l_ql_, l_qn_, tar_, hover_='full'):
    print("_____ def_plot_const _____")
    print(dt.datetime.now(),'\n')
    
    df = df.sort_index()
    is_wave_ = ('WVID' in list(df.columns))
    
    if (tar_ in list(l_qn_)):
        l_col_qn = list(l_qn_)
        l_col_qn.remove(tar_)
        l_col_qn = [tar_] + l_col_qn
        l_col_ql = list(l_ql_)
    elif (tar_ in list(l_ql_)):
        l_col_ql = list(l_ql_)
        l_col_ql.remove(tar_)
        l_col_ql = [tar_] + l_col_ql
        l_col_qn = list(l_qn_)
    else:
        tar_ = list(l_qn_)[0]
        l_col_ql = list(l_ql_)
        l_col_qn = list(l_qn_)
    ##:if
    
    ## Index
    idx_is_date = pd.api.types.is_datetime64_any_dtype(df.index)
    if (idx_is_date): df['IDX_'] = df.index.strftime('%Y/%m/%d %H:%M:%S.%f').str[:-3]
    else:             df['IDX_'] = df.index.values.astype('str')
    
    ## QL (date cat)
    if False:####(idx_is_date): 
        df['Dt_Month'] = df.index.strftime('%Y%b')
        df['Dt_Weak']  = df.index.strftime('%YW%W')
        df['Dt_Day']   = df.index.strftime('%m%d')
        l_col_ql = l_col_ql + ['Dt_Month', 'Dt_Weak', 'Dt_Day']
    ##:if (idx_is_date)
    
    ## QL (refference column)
    df[l_col_ql] = df[l_col_ql].astype('str')
    ## ホバー用の文字列はまとめて作る。hover=simple のときは使わないので作らない
    if (hover_ == 'full') and (0 < len(l_col_ql)):
        l_ql_txt_ = ['"'+df[ql].str[:16]+'"' for ql in l_col_ql[:5]]
        df['QL_'] = l_ql_txt_[0].str.cat(l_ql_txt_[1:], sep=', ')
    else:
        df['QL_'] = ''
    
    ## QL (label encode)
    l_col_ql_lb = []
    d_ql_cl     = {}
    for ql_ in l_col_ql:
        lb_ = ql_ + '_lb'
        df[lb_], label_ = pd.factorize(df[ql_])
        d_ql_cl[ql_] = list(label_)
        l_col_ql_lb.append(lb_)
    ##:for
    
    l_cl_ = []
    for k in list(d_ql_cl.keys()):
        for v in d_ql_cl[k]: l_cl_.append(v)
    ##:for
    
    ## QN (refference column)
    if (hover_ == 'full') and (0 < len(l_col_qn)):
        l_qn_txt_ = [pd.Series(np.char.mod('%.2f', df[qn].to_numpy(dtype=float, na_value=np.nan)), index=df.index) for qn in l_col_qn[:5]]
        df['QN_'] = l_qn_txt_[0].str.cat(l_qn_txt_[1:], sep=', ')
    else:
        df['QN_'] = ''
    
    ## Scaling
    l_col_num = l_col_ql_lb + l_col_qn
    for c in l_col_num:
        df[c+'_ss'] = pp.StandardScaler().fit_transform(df[[c]])
        df[c+'_mm'] = pp.MinMaxScaler().fit_transform(df[[c]])
    ##:for
    for i in range(len(l_col_num)): df[l_col_num[i]+'_mm'] = df[l_col_num[i]+'_mm'] + i*1.0
    
    ## WaveID, WaveDF per Ql*Cl
    d_ql_cl_wvid, d_ql_cl_wvdf = {}, {}
    if (is_wave_):
        ## 波形は WVID ごとに1回だけ切り出し、reset_index もセグメントごとに1回にする
        d_wvdf_ = {k: g.reset_index(drop=True) for k, g in df.groupby('WVID', sort=True)}
        for ql_ in l_col_ql:
            for cl_ in d_ql_cl[ql_]:
                ql_cl_ = ql_+'_'+cl_
                msk_ = (df[ql_] == cl_) & (df['WVID'] != -1)
                d_ql_cl_wvid[ql_cl_] = list(np.sort(df.loc[msk_, 'WVID'].unique()))
                d_ql_cl_wvdf[ql_cl_] = [d_wvdf_[s] for s in d_ql_cl_wvid[ql_cl_]]
            ##:for
        ##:for
    ##:if
    
    ## Qn*Ql*Cl
    l_qn_ql_cl_ = []
    for qn_, ql_ in itr.product(l_col_qn, l_col_ql):
        for cl_ in d_ql_cl[ql_]:
            ql_cl_ = ql_+'_'+cl_
            
            if (is_wave_):
                ## 同じ変数・カテゴリの値の波形は1つのトレースにまとめるので、波形があれば1つ
                if (0 < len(d_ql_cl_wvdf[ql_cl_])): l_qn_ql_cl_.append((qn_, ql_, cl_))
            else:
                l_qn_ql_cl_.append((qn_, ql_, cl_))
            ##:if
        ##:for
    ##:if
    
    ## View Construction
    print('df.columns', len(df.columns))
    print('{}*{}'.format(len(l_col_ql), 4).ljust(4), 'l_col_ql * (org, _lb, _mm, _ss)')
    print('{}*{}'.format(len(l_col_qn), 3).ljust(4), 'l_col_qn * (org, _mm, _ss)')
    print('3'.ljust(4), "['QL_', 'QN_', 'IDX_']")
    if (is_wave_): print('3'.ljust(4), "['WVID', 'WVPT', 'COUT']")
    print()
    
    print("df['QL_'] :", list(df['QL_'][:1]) ,'..')
    print("df['QN_'] :", list(df['QN_'][:1]) ,'..')
    print("df['IDX_']:", df['IDX_'].iloc[0],'~', df['IDX_'].iloc[-1])
    print()
    
    print('d_ql_cl', sum([len(v) for v in d_ql_cl.values()]), '(l_col_ql * class)')
    for k, v in d_ql_cl.items(): print(k, len(v),'\t', "['{}'~'{}']".format(v[0], v[-1]))
    print()
    
    if not(is_wave_):
        print('l_qn_ql_cl_', len(l_qn_ql_cl_), '(l_col_qn * l_col_ql * class)')
        print(l_qn_ql_cl_[:3], '~', l_qn_ql_cl_[-3:],'\n')
    elif (is_wave_):
        print('d_ql_cl_wvdf', len(d_ql_cl_wvdf), [(k, len(v)) for k, v in d_ql_cl_wvdf.items()])
    ##:if
    
    print()
    print(dt.datetime.now(),'\n')
    return df, l_col_ql, l_col_qn, l_qn_ql_cl_, d_ql_cl, d_ql_cl_wvdf
########################################

############### 対話的な折れ線 ###############
## v02a.20230830
def gen_interact_linechart(df, l_ql_, l_qn_, tar_, d_cfg_):
    print("_____ gen_interact_linechart _____")
    print(dt.datetime.now(),'\n')
    
    title     = d_cfg_["title"]
    is_mobile = (__file__[:9] in ["/storage/"])
    
    hover_, _, trans_ms_ = _get_opts(d_cfg_)
    
    ## Define Plot Construction
    df, l_col_ql, l_col_qn, _,_,_ = def_plot_const(df, l_ql_, l_qn_, tar_, hover_)
    df = df.sort_index()
    
    n_rec      = len(df.index)
    n_ql, n_qn = len(l_col_ql), len(l_col_qn)
    
    ## Scaling
    l_col_ql_lb    = [s+'_lb' for s in l_col_ql]
    l_col_ql_lb_ss = [s+'_ss' for s in l_col_ql_lb]
    l_col_ql_lb_mm = [s+'_mm' for s in l_col_ql_lb]
    
    l_col_qn_ss = [s+'_ss' for s in l_col_qn]
    l_col_qn_mm = [s+'_mm' for s in l_col_qn]
    
    l_col_ss = l_col_qn_ss + l_col_ql_lb_ss ####
    l_col_mm = l_col_qn_mm + l_col_ql_lb_mm ####
    
    for c_ in l_col_qn + l_col_ql_lb:
        df[c_+'_ss'] = pp.StandardScaler().fit_transform(df[[c_]])
        df[c_+'_mm'] = pp.MinMaxScaler().fit_transform(df[[c_]])
    ##:for
    
    ## Column Name, Num
    l_col_base = l_col_qn + l_col_ql_lb ####
    l_col_base = [tar_] + [s for s in l_col_base if (s.replace('_lb','') != tar_)] ####
    n_col_base = len(l_col_base)
    
    #### PLOT
    yaxis_domain  = [0.25, 1.0] if (is_mobile) else [0.0, 0.9]
    button_loc_y  = 0.125 if (is_mobile) else 1.075
    button_direc  = 'up' if (is_mobile) else 'down'
    l_t_slider_loc_ = [(0, 0.09, 1), (0, 0.05, 1)] if (is_mobile) else [(0.2, 1.10, 0.75), (0.2, 1.05, 0.75)]
    rgslider_len  = 0.05 if (is_mobile) else 0.05
    fontsize_base = 40   if (is_mobile) else 20
    
    title_text    = '<b>{}</b>  Rec.({})  Col.(QL:{}  QN:{})'.format(title, n_rec, n_ql, n_qn)
    
    #### TRACES
    print("_____ def traces _____")
    def def_trace(df_, y_, psfx_):
        
        width_ = 2.5 ##if (y_nm_==tar_) else 1.5
        msize_ = 5.5 ##if (y_nm_==tar_) else 8.5
        
        ####ind_is_time_ = (str(df_.index.dtype)[:8]=='datetime')
        
        if (hover_ == 'full'):
            hovertemplate_ = ' Var: '+y_[:-3]+' ,  '+'%{hovertext}'
            hovertext_ = 'Val: '  +df_[y_[:-3]].astype('str')+' <br> '\
                + 'Index: '+df_['IDX_'] +' <br> '\
                + 'QL: '   +df_['QL_']  +' <br> '\
                + 'QN: '   +df_['QN_']  +' '
        else:
            ## simple: インデックスと x・y の値だけ
            hovertemplate_ = ' Index: %{hovertext} <br> Var: '+y_[:-3]+' ,  x: %{x},  y: %{y:.3f}'
            hovertext_ = df_['IDX_']
        ##:if
        
        trace_ = go.Scattergl(
            name='{}'.format(y_[:-3])+str(psfx_)
          , x=np.arange(len(df_))####df.index.strftime('%m.%d<br>%H:%M<br>%S.%f').str[:-5]####
          , y=df_[y_]
          , mode='lines' #### markers+lines
          , line={"width": width_}
          , marker={"size": msize_, "symbol": "circle-open-dot"}
          , opacity=0.8
          , hovertemplate=hovertemplate_
          , hovertext=hovertext_
          , hoverlabel={"font": {"size": fontsize_base}, "namelength":0}
        )
        
        return trace_
    ##:def
    
    d_df = {}
    d_df["_idx"] = df
    d_df["_tar"] = df.sort_values([tar_]).reset_index(drop=True)
    
    ## l_traces[:] -> ql+qn > mm/ss > idx/tar sort
    l_traces = []
    t_all_mm_mm, t_all_ss_mm = (0, 0), (0, 0)####
    for i in range(n_col_base):
        ## mm
        scale_ = '_mm'
        for sort_ in ['_idx', '_tar']:
            d_df[sort_][l_col_mm[i]] = d_df[sort_][l_col_mm[i]] + i*1.1
            l_traces.append(def_trace(d_df[sort_], l_col_mm[i], scale_+sort_))
            
            t_all_mm_mm = ( min(t_all_mm_mm[0], d_df[sort_][l_col_mm[i]].min()), max(t_all_mm_mm[1], d_df[sort_][l_col_mm[i]].max()) )####
        ##:for sort_
        
        ## ss
        scale_ = '_ss'
        for sort_ in ['_idx', '_tar']:
            l_traces.append(def_trace(d_df[sort_], l_col_ss[i], scale_+sort_))
            
            t_all_ss_mm = ( min(t_all_ss_mm[0], d_df[sort_][l_col_ss[i]].min()), max(t_all_ss_mm[1], d_df[sort_][l_col_ss[i]].max()) )####
        ##:for sort_
    ##:for i
    
    l_traces_name = [l_traces[s]["name"] for s in range(len(l_traces))]
    
    for i in range(len(l_traces_name)): print('{:>2}/{:>2} col_{:0>2}_{:0>2}'.format(
    i, 
    len(l_traces_name), 
    i%n_col_base, n_col_base
    ), 
    l_traces_name[i][-6:-4],
    l_traces_name[i][-3:],
    l_traces_name[i] if not(l_traces_name[i][:-7].replace('_lb','')==tar_) else '* '+l_traces_name[i],
    )##
    print()
    
    #### Viz
    print("_____ def visibles _____")
    d_l_viz = {}
    for col_ in ['All']:
        for scale_ in ['_mm', '_ss']:
            for sort_ in ['_idx', '_tar']:
                d_l_viz[col_+scale_+sort_] = [(scale_+sort_==s[-7:]) for s in l_traces_name]
            ##:for sort_
        ##:for scale_
    ##:for scale_
    
    for col_ in l_col_base:
        for col2_ in l_col_base:
            for sort_ in ['_idx', '_tar']:
                d_l_viz['_'.join([col_, col2_])+'_ss'+sort_] = [
                   (col_ +'_ss'+sort_==s[:])
                or (col2_+'_ss'+sort_==s[:])
                or (tar_ +'_ss'+sort_==s[:].replace('_lb',''))
                for s in l_traces_name]
            ##:for sort_
        ##:for col2_
    ##:for col_
    
    for k, v in d_l_viz.items(): print(k, len(v), v[:].count(True))##
    print()
    
    #### STEPS of SLIDERS
    print("_____ def steps of sliders _____")
    def def_step(l_anno_, l_l_vis_, l_label_):
        step_ = []
        for i in range(len(l_l_vis_)):
            step_.append({
                'label' : l_label_[i] if (len(l_label_[i])<5) else '{}..'.format(l_label_[i][:4]),
                'method': 'update', ## 'restyle' ##
                'args': [
                    {'visible': l_l_vis_[i]},
                    {'annotations': [{
                        'text': l_anno_[i],
                        'x': 0.995, 'xanchor': 'right', 'xref': 'paper',
                        'y': yaxis_domain[1]-0.015, 'yanchor': 'top', 'yref': 'paper',
                        'align': "left",
                        'bgcolor': 'None', 'bordercolor': 'royalblue',
                        'borderpad': {'l': 15, 'r': 15, 't': 2, 'b': 10},
                        'font': {'color': 'royalblue'},
                        'showarrow': False,
                    }]}
                ],
            })
        ##:for
        return step_
    ##:def
    
    d_steps = {}
    for col_ in ['All']:
        for scale_ in ['_mm', '_ss']:
            d_steps[col_+scale_] = def_step(
                ['  "{}"  <br>   Target: "{}"  <br>   Sorted:  {}  '.format(col_+scale_, tar_, s) for s in ['Index', 'Target']],
                [d_l_viz[col_+scale_+'_idx'], d_l_viz[col_+scale_+'_tar']],
                ['Idx', 'Tar']
            )
        ##:for scale_
    ##:for col_
    
    for col_ in l_col_base:
        for scale_ in ['_ss']:
            d_steps[col_+'_idx'] = def_step(
                ['  "{}"  <br>  "{}"  <br>   Target: "{}"  <br>   Sorted:  Index  '.format(col_, s, tar_) for s in l_col_base],
                [d_l_viz['_'.join([col_, col2_])+scale_+'_idx'] for col2_ in l_col_base],
                ['']*len(l_col_base)
            )
            d_steps[col_+'_tar'] = def_step(
                ['  "{}"  <br>  "{}"  <br>   Target: "{}"  <br>   Sorted:  Target '.format(col_, s, tar_) for s in l_col_base],
                [d_l_viz['_'.join([col_, col2_])+scale_+'_tar'] for col2_ in l_col_base],
                l_col_base
            )
        ##:for scale_
    ##:for col_
    
    for k, v in d_steps.items(): print(k, [s['label'] for s in v], len(v[0]['args'][0]['visible']))##
    print()
    
    #### SLIDERS
    print("_____ def sliders _____")
    def def_slider(sl1_step_, sl2_step_, l_loc_):
        slider_ = [
        { 'steps': sl1_step_
        , 'x': l_loc_[0][0], 'xanchor': 'left'
        , 'y': l_loc_[0][1], 'yanchor': 'top'
        , 'len': l_loc_[0][2]
        , 'minorticklen': fontsize_base*0.5
        , 'active': 0
        , 'currentvalue': {"visible": False}#### True, 'xanchor': 'left', 'offset': 0, 'prefix': 'Sort by Index: ', 'suffix': ''}####
        , 'bgcolor': "blue"
        , 'activebgcolor': "snow"
        , 'borderwidth': 2.5
        , 'transition': go.layout.slider.Transition(duration=trans_ms_)
        },
        { 'steps': sl2_step_
        , 'x': l_loc_[1][0], 'xanchor': 'left'
        , 'y': l_loc_[1][1], 'yanchor': 'top'
        , 'len': l_loc_[1][2]
        , 'minorticklen': fontsize_base*0.5
        , 'active': 0
        , 'currentvalue': {"visible": False}
        , 'bgcolor':"blue"
        , 'activebgcolor':"snow"
        , 'borderwidth': 2.5
        , 'transition': go.layout.slider.Transition(duration=trans_ms_)
        }
        ]
        return slider_
    ##:def
    
    d_sliders = {}
    for col_ in ['All']:
        for scale_ in ['_mm', '_ss']:
            d_sliders[col_+scale_+'_sort'] = def_slider(
              d_steps[col_+scale_]
            , []
            , [(0.5, button_loc_y+0.005, 0.35), (None, None, None)]
            )
        ##:for scale_
    ##:for col_
    
    for col_ in l_col_base:
        d_sliders[col_] = def_slider(
          d_steps[col_+'_idx']
        , d_steps[col_+'_tar']
        , l_t_slider_loc_
        )
    ##:for col_
    
    for k, v in d_sliders.items(): print(k, list(v[0].keys()), list(v[1].keys()))##
    print()
    
    #### BUTTONS
    print("_____ def buttons _____")
    def def_button(y_, l_viz_, l_sl_):
        y_lbl = y_.replace('_lb','')
        if (y_lbl==tar_): y_lbl = '* ' + y_lbl
        y_lbl = y_lbl.replace('_mm','_MM').replace('_ss','_SS')
        
        if (y_[:3]=='All'):
            if (y_[4:6]=='mm'): y_range_ = [int(t_all_mm_mm[0] - 1.5), int(t_all_mm_mm[1] + 1.5)]####
            if (y_[4:6]=='ss'): y_range_ = [int(t_all_ss_mm[0] - 1.5), int(t_all_ss_mm[1] + 1.5)]####
        else:
            y_min_ = d_df['_idx'][y_+'_ss'].min() if (y_ in l_col_qn) else d_df['_idx'][y_.replace('_lb','')+'_lb_ss'].min()
            y_max_ = d_df['_idx'][y_+'_ss'].max() if (y_ in l_col_qn) else d_df['_idx'][y_.replace('_lb','')+'_lb_ss'].max()
            y_range_ = [int(y_min_ - 1.5), int(y_max_ + 1.5)]
        ##:if
        
        button_ = {
          'name' : '{0}'.format(y_)
        , 'label': '  {0}    '.format(y_lbl if len(y_lbl)<=16 else y_lbl[:12]+".."+y_lbl[-4:])
        , 'method': 'update'
        , 'args': [
            { 'visible': l_viz_}
          , { 'title': title_text
            , 'sliders': l_sl_
            , 'rangeslider': dict(visible=True, thickness=rgslider_len)
            , 'yaxis.range': y_range_
            , 'annotations': [{
                'text': '  "{}"  <br>   Target: "{}"  <br>   Sorted:  Index  '.format(y_, tar_),
                'x': 0.995, 'xanchor': 'right', 'xref': 'paper',
                'y': yaxis_domain[1]-0.015, 'yanchor': 'top', 'yref': 'paper',
                'align': "left",
                'bgcolor': 'None', 'bordercolor': 'royalblue',
                'borderpad': {'l': 15, 'r': 15, 't': 2, 'b': 10},
                'font': {'color': 'royalblue'},
                'showarrow': False,
            }]
            }
          ]
        }
        return button_
    ##:def
    
    l_buttons = []
    for col_ in ['All']:
        for scale_ in ['_mm', '_ss']:
            l_buttons.append(def_button(
              col_+scale_
            , d_l_viz[col_+scale_+'_idx']
            , d_sliders[col_+scale_+'_sort']))
        ##:for scale_
    ##:for col_
    
    for col_ in l_col_base:
        l_buttons.append(def_button(
          col_
        , d_l_viz['_'.join([col_, col_])+'_ss'+'_idx']
        , d_sliders[col_]))
    ##:for col_
    
    for b in l_buttons: print(b['name'], b['label'], b['method'], 'args', [list(d.keys()) for d in b['args']])##
    print()
    
    #### LAYOUT
    if (is_mobile): template_ = 'plotly'##['ggplot2', 'seaborn', 'simple_white', 'plotly', 'plotly_white', 'plotly_dark', 'presentation', 'xgridoff', 'ygridoff', 'gridon', 'none'][int(dt.datetime.now().strftime('%S'))//11]#### テンプレートをランダムで変化
    else: template_ = 'plotly'
    print(template_)##
    
    layout = go.Layout(
        template=template_
    ,   title=dict(
            text=template_
        ,   x=0.015, y=0.985
        ,   xanchor='left', yanchor='top'
        )
    ,   xaxis=dict(title=''
        ,   domain=[0.0, 1.0]
        ,   rangeslider=dict(visible=True, thickness=rgslider_len)
        ####, ticks='', tickmode='array', tickvals=list(range(len(df)))####
        )
    ,   yaxis=dict(title=''
        ,   domain=yaxis_domain
        )
    ,   font=dict(size=fontsize_base*0.75)
    ,   sliders=d_sliders["All_mm_sort"]
    ,   updatemenus=[dict(
            buttons=l_buttons
        ,   x=0.0, xanchor='left'
        ,   y=button_loc_y,   yanchor='top'
        ,   direction=button_direc
        ,   active=-1
        ,   showactive=True)]
    ,   showlegend=False
    )
    # print(layout,'\n')##
    
    ## プロットを作成（開いた直後は最初のボタン All_MM の状態にする）
    _set_visible(l_traces, d_l_viz['All_mm_idx'])
    fig_ = go.Figure(dict(data=l_traces, layout=layout))
    
    #print("fig.data"  , fig_.data  ,'\n')##
    #print("fig.layout", fig_.layout,'\n')##
    #print("fig.frames", fig_.frames,'\n')##
    
    print()
    print(dt.datetime.now())
    print("_______________",'\n')
    return fig_
##:def
########################################

############### 対話的な散布図 ###############
## v02c.20230903
def gen_interact_scatter(df, l_ql_, l_qn_, tar_, d_cfg_):
    print("_____ gen_interact_linechart _____")
    print(dt.datetime.now(),'\n')
    
    title     = d_cfg_["title"]
    is_mobile = (__file__[:9] in ["/storage/"])
    
    hover_, _, trans_ms_ = _get_opts(d_cfg_)
    
    ## Define Plot Construction
    df, l_col_ql, l_col_qn,_, d_ql_cl,_ = def_plot_const(df, l_ql_, l_qn_, tar_, hover_)
    df = df.sort_index()
    
    #### dev*
    df['ind_no'] = np.arange(len(df))
    l_col_qn = ['ind_no'] + l_col_qn
    print(df['ind_no'].describe())##
    print(l_col_qn)##
    #### *dev
    
    ## Target is Ql/Qn
    tar_is_ql  = (tar_ in l_col_ql)
    
    n_rec      = len(df.index)
    n_ql, n_qn = len(l_col_ql), len(l_col_qn)
    
    #### PLOT
    yaxis_domain  = [0.25, 1.0] if (is_mobile) else [0.0, 0.9]
    button_loc_y  = 0.155 if (is_mobile) else 1.075
    button_direc  = 'up' if (is_mobile) else 'down'
    l_t_slider_loc_ = [(0, 0.12, 1), (0, 0.05, 1)] if (is_mobile) else [(0.2, 1.115, 0.75), (0.2, 1.015, 0.75)]
    fontsize_base = 40 if (is_mobile) else 20
    
    title_text    = '<b>{}</b>  Rec.({})  Col.(QL:{}  QN:{})'.format(title, n_rec, n_ql, n_qn)
    
    #### TRACES
    print("_____ def traces _____")
    def def_trace(df_, x_, c_):
        
        if (tar_is_ql):
            #### dev*
            ####y_ = tar_+"_lb"
            y_ = 'ind_no'
            #### *dev
            arr_fact_ql, l_cl_ = pd.factorize(df_[tar_+'_lb'])
            clrscale_ = px.colors.qualitative.Vivid
            ## 点ごとの色のリストではなく、カテゴリの番号とカラースケールで渡す（plotly の検査が1点ずつにならない）
            marker_line_ = {
                "width": 8.5 if (is_mobile) else 5.5,
                "color": arr_fact_ql,
                "colorscale": _discrete_colorscale([clrscale_[i] for i in range(len(l_cl_))]),
                "cmin": 0, "cmax": max(len(l_cl_) - 1, 1),
            } if (c_ != tar_) else {"width": 1.5, "color": 'white'}
        else:
            y_ = tar_
            marker_line_ = {"width": 1.5, "color": 'white'}
        ##:if (tar_is_ql)
        
        ## color is ql/qn
        if (c_ in l_col_ql):
            arr_fact_ql, l_cl_ = pd.factorize(df_[c_+'_lb'])
            l_cl_, n_cl_ = list(l_cl_), len(l_cl_)
            l_clrscale_ql = [px.colors.qualitative.Vivid, px.colors.qualitative.Plotly] # Vivid Plotly D3 Dark2 Set2 Dark24 Bold # px.colors.sequential.Rainbow #
            if   (n_cl_<=11):    clrscale_ = l_clrscale_ql[0]
            elif (11<n_cl_<=21): clrscale_ = l_clrscale_ql[0] + l_clrscale_ql[1]
            else: clrscale_ = l_clrscale_ql[0] + l_clrscale_ql[1] + l_clrscale_ql[0]*int((n_cl_-21)/11+1)
            
            marker_color_ = {
                  "color": arr_fact_ql
                , "colorscale": _discrete_colorscale([clrscale_[i] for i in range(n_cl_)])
                , "cmin": 0, "cmax": max(n_cl_ - 1, 1)
                , "showscale": False
            }
            hover_bg_ = None  # 省略すると、ホバーの背景は点の色になる
        ##:if (c_ in l_col_ql)
        
        if (c_ in l_col_qn):
            marker_color_ = {
                  "color": df_[c_]
                , "colorscale": "Blues"
                , "showscale": False
            }
            hover_bg_ = 'royalblue'
        ##:if (c_ in l_col_qn)
        
        if (hover_ == 'full'):
            c_hover_ = c_ if (c_ not in [x_, y_]) else l_col_ql[0]
            ## 質的変数（col_def の categorical）なら文字として、それ以外は数値として表示する（データ型では判別しない）
            if (c_hover_ in l_col_ql): df_['c_str_'] = df_[c_hover_].map('\"{}\"'.format)
            else: df_['c_str_'] = df_[c_hover_].map('{:.2f}'.format)
            hovertemplate_ = ' x: %{x:.2f}, y: %{y:.2f}, c: %{hovertext}'
            hovertext_ = df_['c_str_'] +'<br> '\
                + 'index: ' + df_['IDX_'] +'<br> '\
                + 'QL: '    + df_['QL_']  +'<br> '\
                + 'QN: '    + df_['QN_']  +' '
        else:
            ## simple: インデックスと x・y の値だけ
            hovertemplate_ = ' Index: %{hovertext} <br> x: %{x:.2f}, y: %{y:.2f}'
            hovertext_ = df_['IDX_']
        ##:if
        
        hoverlabel_ = {"font":{"size": fontsize_base}, "namelength": 0}
        if (hover_bg_ is not None): hoverlabel_["bgcolor"] = hover_bg_
        
        trace_ = go.Scattergl(##go.Scatter(
            name='{}_{}'.format(x_, c_)
          , x=df_[x_], y=df_[y_]
          , mode='markers'
          , opacity=0.65
          , marker={**marker_color_
            , "line" : marker_line_
            , "size" : fontsize_base*1.0 if (is_mobile) else fontsize_base*1.25
          }
          , hovertemplate=hovertemplate_
          , hovertext=hovertext_
          , hoverlabel=hoverlabel_
        )
        
        return trace_
    ##:def
    
    ## l_traces[:] -> ql+qn > mm/ss > idx/tar sort
    l_traces = []
    for qn_ in l_col_qn:
        for qlqn_ in l_col_ql + l_col_qn:
            l_traces.append(def_trace(df, qn_, qlqn_))
        ##:for qnql_
    ##:for c1_
    
    l_traces_name = [l_traces[s]["name"] for s in range(len(l_traces))]
    
    for i in range(len(l_traces_name)): print(i, l_traces_name[i] if not(l_traces_name[i][:len(tar_)]==tar_) else '* '+l_traces_name[i])##
    print()##
    
    #### Viz
    print("_____ def visibles _____")
    d_l_viz = {}
    for qn_ in l_col_qn:
        for qlqn_ in l_col_ql + l_col_qn:
            d_l_viz['_'.join([qn_, qlqn_])] = ['_'.join([qn_, qlqn_])==s[:] for s in l_traces_name]
        ##:for qnql_
    ##:for col_
    
    for k, v in d_l_viz.items(): print(k, len(v), v[:].count(True))##
    print()##
    
    #### STEPS of SLIDERS
    print("_____ def steps of sliders _____")
    def def_step(l_l_vis_, l_step_):
        step_ = []
        for i in range(len(l_l_vis_)):
            ## stats (annotation)
            d_ql_cl_n = {}
            for k, l in d_ql_cl.items():
                for v in l:
                     ql_cl = k+'_'+str(v)
                     d_ql_cl_n[ql_cl] = int((df[k] == v).sum())
                 ##:for
            ##:for
            
            c_ = l_step_[i]
            if (c_ in l_col_ql):
                if (len(d_ql_cl[c_])<=8):##
                        label_ = [' "{}" (n={}, {:.1f}%) '.format(v[:16], d_ql_cl_n[c_+'_'+v], (d_ql_cl_n[c_+'_'+v]/n_rec)*100) for v in d_ql_cl[c_]]
                        label_text_ = ' {} ({}) <br> {} '.format(c_, len(d_ql_cl[c_]), " <br> ".join(label_))
                else:
                    label_ = [' "{}" (n={}, {:.1f}%) '.format(v[:16], d_ql_cl_n[c_+'_'+v], (d_ql_cl_n[c_+'_'+v]/n_rec)*100) for v in d_ql_cl[c_][:8]]
                    label_text_ = ' {} ({}) <br> {} '.format(c_, len(d_ql_cl[c_]), " <br> ".join(label_)+"<br> ... ")
                ##:if
            else:
                label_ = ['{}  {:>6.2f}'.format(s[0], s[1]) for s in [('avr', df[c_].mean()), ('std', df[c_].std()), ('min', df[c_].min()), ('25%', df[c_].quantile(0.25)), ('med', df[c_].median()), ('75%', df[c_].quantile(0.75)), ('max', df[c_].max())]]
                label_text_ = ' {} <br>  {} '.format(c_, " <br>  ".join(label_))
            ##:if
            
            step_.append({
                'label' : l_step_[i] if (len(l_step_[i])<5) else '{}..'.format(l_step_[i][:4]),
                'method': 'update', ## 'restyle' ##
                'args': [
                    {'visible': l_l_vis_[i]},
                    {'annotations': [{
                        'text': label_text_,
                        'x': 0.995, 'xanchor': 'right', 'xref': 'paper',
                        'y': yaxis_domain[1]-0.015, 'yanchor': 'top', 'yref': 'paper',
                        'align': "left",
                        'bgcolor': 'None', 'bordercolor': 'royalblue',
                        'borderpad': {'l': 15, 'r': 15, 't': 2, 'b': 10},
                        'font': {'color': 'royalblue'},
                        'showarrow': False,
                    }]}
                ],
            })
        ##:for
        return step_
    ##:def
    
    d_steps = {}
    for qn1_ in l_col_qn:
        d_steps[qn1_+'_ql'] = def_step(
            [d_l_viz['_'.join([qn1_, ql_])] for ql_ in l_col_ql],
            l_col_ql
        )
        d_steps[qn1_+'_qn'] = def_step(
            [d_l_viz['_'.join([
                qn1_, 
                qn2_ if (qn2_ not in (qn1_, tar_, l_col_qn[0])) else l_col_ql[0]]
            )] for qn2_ in l_col_qn],
            l_col_qn
        )
    ##:for col_
    
    for k, v in d_steps.items(): print(k, [s['label'] for s in v], len(v[0]['args'][0]['visible']))##
    print()##
    
    #### SLIDERS
    print("_____ def sliders _____")
    def def_slider(sl1_step_, sl2_step_, l_loc_):
        slider_ = [
        { 'steps': sl1_step_
        , 'x': l_loc_[0][0], 'xanchor': 'left'
        , 'y': l_loc_[0][1], 'yanchor': 'top'
        , 'len': l_loc_[0][2]
        , 'minorticklen': fontsize_base*0.5
        , 'active': 0
        , 'currentvalue': {"visible": False}
        , 'bgcolor': "blue"
        , 'activebgcolor': "snow"
        , 'borderwidth': 2.5
        , 'transition': go.layout.slider.Transition(duration=trans_ms_)
        },
        { 'steps': sl2_step_
        , 'x': l_loc_[1][0], 'xanchor': 'left'
        , 'y': l_loc_[1][1], 'yanchor': 'top'
        , 'len': l_loc_[1][2]
        , 'minorticklen': fontsize_base*0.5
        , 'active': 0
        , 'currentvalue': {"visible": False}
        , 'bgcolor':"blue"
        , 'activebgcolor':"snow"
        , 'borderwidth': 2.5
        , 'transition': go.layout.slider.Transition(duration=trans_ms_)
        }
        ]
        return slider_
    ##:def
    
    d_sliders = {}
    for c1_ in l_col_qn:
        d_sliders[c1_] = def_slider(
          d_steps[c1_+'_ql']
        , d_steps[c1_+'_qn']
        , l_t_slider_loc_
        )
    ##:for col_
    
    for k, v in d_sliders.items(): print(k, list(v[0].keys()), list(v[1].keys()))##
    print()##
    
    #### BUTTONS
    print("_____ def buttons _____")
    def def_button(x_, l_viz_, l_sl_):
        #### dev*
        ####y_ = tar_+'_lb' if (tar_is_ql) else tar_
        y_ = 'ind_no' if (tar_is_ql) else tar_
        #### *dev
        x_lbl = x_.replace('_lb','')
        if (x_lbl==tar_): x_lbl = '* ' + x_lbl
        
        button_ = {
          'name' : '{0}'.format(x_)
        , 'label': '  {0}    '.format(x_lbl if len(x_lbl)<=16 else x_lbl[:12]+".."+x_lbl[-4:])
        , 'method': 'update'
        , 'args': [
            { 'visible': l_viz_}
          , { 'title': title_text
            , 'xaxis': {'title': x_}
            , 'yaxis': {'title': y_, 'domain': yaxis_domain}
            , 'sliders': l_sl_
            , 'annotations': [{
                'text': '  {}  '.format(l_col_ql[0]),
                'x': 0.995, 'xanchor': 'right', 'xref': 'paper',
                'y': yaxis_domain[1]-0.015, 'yanchor': 'top', 'yref': 'paper',
                'align': "left",
                'bgcolor': 'None', 'bordercolor': 'royalblue',
                'borderpad': {'l': 15, 'r': 15, 't': 2, 'b': 10},
                'font': {'color': 'royalblue'},
                'showarrow': False,
            }]
            }
          ]
        }
        return button_
    ##:def
    
    l_buttons = []
    for qn_ in l_col_qn:
        l_buttons.append(def_button(
          qn_
        , d_l_viz['_'.join([qn_, l_col_ql[0]])]
        , d_sliders[qn_]
        ))
    ##:for col_
    
    for b in l_buttons: print(b['name'], b['label'], b['method'], 'args', [list(d.keys()) for d in b['args']])##
    print()##
    
    #### LAYOUT
    if (is_mobile): template_ = 'plotly'##['ggplot2', 'seaborn', 'simple_white', 'plotly', 'plotly_white', 'plotly_dark', 'presentation', 'xgridoff', 'ygridoff', 'gridon', 'none'][int(dt.datetime.now().strftime('%S'))//11]#### テンプレートをランダムで変化
    else: template_ = 'plotly'
    print(template_)##
    
    layout = go.Layout(
        template=template_
    ,   title=dict(
            text=template_
        ,   x=0.015, y=0.985
        ,   xanchor='left', yanchor='top'
        )
    ,   xaxis=dict(title=l_col_qn[0]
        ,   domain=[0.0, 1.0]
        )
    #### dev*
    ####,   yaxis=dict(title=tar_+"_lb" if (tar_is_ql) else tar_
    ,   yaxis=dict(title='ind_no' if (tar_is_ql) else tar_
    #### *dev
        ,   domain=yaxis_domain
        )
    ,   font=dict(size=fontsize_base*0.75)
    ,   sliders=d_sliders[l_col_qn[0]]
    ,   updatemenus=[dict(
            buttons=l_buttons
        ,   x=0.0, xanchor='left'
        ,   y=button_loc_y,   yanchor='top'
        ,   direction=button_direc
        ,   active=-1
        ,   showactive=True)]
    ,   showlegend=False
    )
    # print(layout,'\n')##
    
    ## プロットを作成（開いた直後は最初のボタンの状態にする）
    _set_visible(l_traces, d_l_viz['_'.join([l_col_qn[0], l_col_ql[0]])])
    fig_ = go.Figure(dict(data=l_traces, layout=layout))
    
    #print("fig.data"  , fig_.data  ,'\n')##
    #print("fig.layout", fig_.layout,'\n')##
    #print("fig.frames", fig_.frames,'\n')##
    
    print()
    print(dt.datetime.now())
    print("_______________",'\n')
    return fig_
##:def
########################################

############### 対話的な箱ひげ、度数分布 ###############
## v01b.20230709
def gen_interact_dist(df, l_ql_, l_qn_, tar_, d_cfg_):
    print("_____ gen_interact_distribution_chart _____")
    print(dt.datetime.now(),'\n')
    
    title     = d_cfg_["title"]
    is_mobile = (__file__[:9] in ["/storage/"])
    
    hover_, points_, trans_ms_ = _get_opts(d_cfg_)
    
    ## Define Plot Construction
    df, l_col_ql, l_col_qn,_, d_ql_cl,_ = def_plot_const(df, l_ql_, l_qn_, tar_, hover_)
    
    n_rec      = len(df.index)
    n_ql, n_qn = len(l_col_ql), len(l_col_qn)
    boxpoints_ = d_cfg_.get("boxpoints", 'all')
    
    ## Target is Ql/Qn
    tar_is_ql  = (tar_ in l_col_ql)
    if (tar_is_ql): qn_y = l_col_qn[0]
    else:           qn_y = tar_
    
    d_ql_cl_n = {}
    for k, l in d_ql_cl.items():
         for v in l:
             ql_cl = k+'_'+str(v)
             d_ql_cl_n[ql_cl] = int((df[k] == v).sum())
         ##:for
    ##:for
    
    #### PLOT
    title_text    = '<b>{}</b>  Rec.({})  Col.(QL:{}  QN:{})'.format(title, n_rec, n_ql, n_qn)
    
    yaxis_domain  = [0.15, 1.0] if (is_mobile) else [0.0, 0.975] # [0.25, 1.0]
    button_loc_y  = 0.075 if (is_mobile) else 1.075 # 0.155
    button_direc  = 'up' if (is_mobile) else 'down'
    l_t_slider_loc_ = [(0, 0.035, 1)] if (is_mobile) else [(0.2, 1.105, 0.75)] # (0, 0.12, 1)
    fontsize_base = 40 if (is_mobile) else 20
    
    #### TRACES
    print("_____ def traces _____")
    ## 点のホバー（点を描かないときは付けない）
    if (points_ is False):
        vio_template_ = ' Val: %{y:.3f}    Cat: %{x} '
        vio_text_     = None
    elif (hover_ == 'full'):
        vio_template_ = ' Val: %{y:.3f}    Cat: %{x} <br>%{hovertext}'
        vio_text_     = ' index: ' + df['IDX_'] + '<br> '\
          + 'QL: '    + df['QL_']  + '<br> '\
          + 'QN: '    + df['QN_']  + ' '
    else:
        ## simple: インデックスと値（x・y）だけ
        vio_template_ = ' Index: %{hovertext} <br> Val: %{y:.3f}    Cat: %{x}'
        vio_text_     = df['IDX_']
    ##:if
    
    def def_trace_vio(df_, qn_, ql_):
        trace_ = go.Violin(##side='positive',
          y=df_[qn_]
        , x=df_[ql_] if (ql_ != '') else [qn_]*len(df_)
        , fillcolor=None
        , line_color=None
        , points=points_ ## 'all' / 'outliers' / False
        , box={
          "visible": True,
          "fillcolor": None,
          "line":{"width": 2.5, "color": None},
          "width": 0.45
          }
        , hovertemplate=vio_template_
        , hovertext=vio_text_
        , hoverlabel={"font": {"size": fontsize_base}, "namelength": 0}
        )
        return trace_
    ##:def
    
    def def_trace_box(df_, qn_, ql_):
        trace_ = go.Box(
          x=df_[ql_], y=df_[qn_]
        , boxmean=True
        , boxpoints=boxpoints_
        , whiskerwidth=1.0
        )
        return trace_
    ##:def
    
    def def_trace_hist(df_, qn_, ql_):
        trace_ = go.Histogram(x=df_[qn_])
        return trace_
    ##:def
    
    l_traces = []
    for qn_x in l_col_qn:
        for ql in ['']+l_col_ql:
            l_traces.append(def_trace_vio(df, qn_x, ql))
        ##:for
    ##:for
    
    #### STEPS of SLIDERS
    print("_____ def steps of sliders, visibles _____")
    def def_step(x_, l_ql_):
        step_ = []
        for ql_ in l_ql_:
            sl_lbl = '* '+ql_ if (ql_==tar_) else ql_
            
            if (ql_ != ''):
                if (len(d_ql_cl[ql_])<=8):##
                    label_      = ['"{}" (n={}, {:.1f}%)'.format(v, d_ql_cl_n[ql_+'_'+v], (d_ql_cl_n[ql_+'_'+v]/n_rec)*100) for v in d_ql_cl[ql_]]
                    label_text_ = ' {} ({}) <br> {}'.format(ql_, len(d_ql_cl[ql_]), " <br> ".join(label_))
                else:
                    label_      = ['"{}" (n={}, {:.1f}%)'.format(v, d_ql_cl_n[ql_+'_'+v], (d_ql_cl_n[ql_+'_'+v]/n_rec)*100) for v in d_ql_cl[ql_][:8]]
                    label_text_ = ' {} ({}) <br> {}'.format(ql_, len(d_ql_cl[ql_]), " <br> ".join(label_)+"<br> ... ")
                ##:if
            ##:if
            
            annotations_ = [dict(
              text=label_text_ if (ql_ != '') else ql_
            , xref='paper', x=0.995
            , yref='paper', y=yaxis_domain[1]-0.015, yanchor='top'
            , bgcolor='None', bordercolor='royalblue', borderpad=dict(l=15, r=15, t=2, b=10)
            , font={"color": 'royalblue'}
            , align='left'
            , showarrow=False)]
            
            step_.append({ 'label': sl_lbl
            , 'method': 'update'
            , 'args': [
                {'visible': [(k+'_'+j==x_+'_'+ql_) for k in l_col_qn for j in ['']+l_col_ql]}
              , { 'xaxis': {'title': ql_, "domain": [0.0,1.0]
                , "tickmode": 'array'
                , "tickvals": None
                , "ticktext": None
                }
                , 'annotations': annotations_
                  }
              , {'title': ql_}
              ]
            })
        ##:for
        return step_
    ##:def
    
    d_steps = {}
    for qn_x in l_col_qn: d_steps[qn_x] = def_step(qn_x, ['']+l_col_ql)
    
    #### SLIDERS
    print("_____ def sliders _____")
    def def_slider(x_, l_loc_):
        slider_ = [{
          'x': l_loc_[0][0], 'xanchor': 'left'
        , 'y': l_loc_[0][1], 'yanchor': 'top'
        , 'len': l_loc_[0][2]
        , 'minorticklen': fontsize_base*0.5
        , 'active': 0, 'currentvalue': {"visible": False}
        , 'bgcolor':"blue", 'activebgcolor':"snow"
        , 'borderwidth': 2.5
        , 'transition': go.layout.slider.Transition(duration=trans_ms_)
        , 'steps': d_steps[x_]
        }]
        return slider_
    ##:def
    
    d_sliders = {}
    for qn_x in l_col_qn: d_sliders[qn_x] = def_slider(qn_x, l_t_slider_loc_)
    
    #### BUTTONS
    print("_____ def buttons _____")
    def def_button(y_, ql_):
        y_lbl = y_.replace('_lb','')
        if (y_lbl==tar_): y_lbl = '* ' + y_lbl
        
        if (len(d_ql_cl[ql_])<=8):##
            label_      = ['"{}" (n={}, {:.1f}%)'.format(v, d_ql_cl_n[ql_+'_'+v], (d_ql_cl_n[ql_+'_'+v]/n_rec)*100) for v in d_ql_cl[ql_]]
            label_text_ = ' {} ({}) <br> {}'.format(ql_, len(d_ql_cl[ql_]), " <br> ".join(label_))
        else:
            label_      = ['"{}" (n={}, {:.1f}%)'.format(v, d_ql_cl_n[ql_+'_'+v], (d_ql_cl_n[ql_+'_'+v]/n_rec)*100) for v in d_ql_cl[ql_][:8]]
            label_text_ = ' {} ({}) <br> {}'.format(ql_, len(d_ql_cl[ql_]), " <br> ".join(label_)+"<br> ... ")
        ##:if
        
        annotations_ = [dict(
          text=label_text_
        , xref='paper', x=0.995
        , yref='paper', y=yaxis_domain[1]-0.015, yanchor='top'
        , bgcolor='None', bordercolor='royalblue', borderpad=dict(l=15, r=15, t=2, b=10)
        , font={"color":'royalblue'}
        , align='left'
        , showarrow=False)]
        
        button_ = {
          'name' : '{0}'.format(y_)
        , 'label': '  {0}    '.format(y_lbl if len(y_lbl)<=16 else y_lbl[:12]+".."+y_lbl[-4:])
        , 'method': 'update'
        , 'args': [
            { 'visible': [(k+'_'+j==y_+'_'+'') for k in l_col_qn for j in ['']+l_col_ql]}
          , { 'title': title_text
            , 'xaxis': {'title': ql_, "domain": [0.0,1.0]
              , "tickmode": 'array'
              , "tickvals": None
              , "ticktext": None
              }
            , 'yaxis': {'title': y_ , "domain": yaxis_domain}
            , 'annotations': annotations_
            , 'sliders': [d_sliders[y_][0]]
            }
          ]
        }
        return button_
    ##:def
    
    l_buttons = []
    for qn in l_col_qn: l_buttons.append(def_button(qn, l_col_ql[0]))
    
    #### LAYOUT
    if (is_mobile): template_ = 'plotly'##['ggplot2', 'seaborn', 'simple_white', 'plotly', 'plotly_white', 'plotly_dark', 'presentation', 'xgridoff', 'ygridoff', 'gridon', 'none'][int(dt.datetime.now().strftime('%S'))//11]#### テンプレートをランダムで変化
    else: template_ = 'plotly'
    
    layout = go.Layout(
        template=template_
    ,   title=dict(
            text=template_
        ,   x=0.015, y=0.985
        ,   xanchor='left', yanchor='top')
    ,   xaxis=dict(title=''  , domain=[0.0,1.0])
    ,   yaxis=dict(title=qn_y, domain=yaxis_domain)
    ,   font=dict(size=fontsize_base*0.75)
    ,   sliders=None
    ,   updatemenus=[dict(
            buttons=l_buttons
        ,   x=0.0, xanchor='left'
        ,   y=button_loc_y, yanchor='top'
        ,   direction=button_direc
        ,   active=-1
        ,   showactive=True)]
    ,   showlegend=False
    )
    
    ## プロットを作成（開いた直後は最初のボタンの状態にする）
    _set_visible(l_traces, [(k+'_'+j==l_col_qn[0]+'_') for k in l_col_qn for j in ['']+l_col_ql])
    fig_ = go.Figure(dict(data=l_traces, layout=layout))
    #print("fig.data"  , fig_.data  ,'\n')##
    #print("fig.layout", fig_.layout,'\n')##
    #print("fig.frames", fig_.frames,'\n')##
    
    print()
    print(dt.datetime.now())
    print("_______________",'\n')
    return fig_
##:def
########################################

############### 対話的な重ね合わせ波形 ############
def gen_interact_layered_wave(df, l_col_ql, l_col_qn, tar_, d_cfg_):
    
    title = d_cfg_["title"]
    is_mobile = (__file__[:9] in ["/storage/"])
    
    # None/空文字はカテゴリ名ではない。既存の有効な列だけを選択する。
    ql_to_v_cl = [q for q in d_cfg_.get("ql_to_v_cl", [])
                  if q not in (None, '') and q in l_col_ql]
    ql_to_v_cl_is = bool(ql_to_v_cl)
    
    hover_, _, trans_ms_ = _get_opts(d_cfg_)
    
    ## Define Plot Construction
    df, l_col_ql, l_col_qn, l_qn_ql_cl_, d_ql_cl, d_ql_cl_wvdf = def_plot_const(df, l_col_ql, l_col_qn, tar_, hover_)
    
    n_rec      = len(df.index)
    n_ql, n_qn = len(l_col_ql), len(l_col_qn)
    if n_ql == 0:
        raise ValueError("overlap にはカテゴリが1列以上必要です。呼び出し側で疑似カテゴリを追加してください")
    n_wave     = int( sum([len(v) for k,v in d_ql_cl_wvdf.items()]) / n_ql )
    avr_wv_len = int( sum([len(d_ql_cl_wvdf[k][0]) if (0<len(d_ql_cl_wvdf[k])) else 0 for k in list(d_ql_cl_wvdf.keys())]) )
    print(title, n_wave, avr_wv_len, n_rec, n_ql, n_qn, tar_, '\n')##
    
    d_qn_range = {}
    if (ql_to_v_cl_is):
        def calc_range_(d_, pct_):
            min_ = d_.min()
            max_ = d_.max()
            rng_ = abs(max_ - min_)
            min_, max_ = min_ - rng_*pct_, max_ + rng_*pct_
            return (min_, max_) 
        ##:der
        
        d_qn_range['x'] = calc_range_(df.query('WVPT !=-1')['WVPT'], 0.05)
        
        for qn_ in l_col_qn:
            d_qn_range[qn_+'_y'] = calc_range_(df[qn_], 0.05)
        ##:for
    ##:if
    
    #### PLOT
    yaxis_domain  = [0.25, 1.0] if (is_mobile) else [0.0, 0.9]
    button_loc_y  = 0.155 if (is_mobile) else 1.075
    button_direc  = 'up' if (is_mobile) else 'down'
    l_t_slider_loc_ = [(0, 0.12, 1), (0, 0.05, 1)] if (is_mobile) else [(0.2, 1.115, 0.75), (0.2, 1.015, 0.75)]
    fontsize_base = 40   if (is_mobile) else 20
    
    title_text    = '<b>{}</b>  Wave({})  Col.(QL:{}  QN:{})'.format(title, n_wave, n_ql, n_qn)
    print(title_text)##
    
    #### TRACES, Viz ####
    print("_____ def traces, visibles _____")
    ## 同じカテゴリの値の波形の x とホバー文字列は、変数（qn）によらず同じなので1回だけ作る
    d_xt_cache = {}
    def _wave_x_text(ql_cl_, l_df_, ql_):
        if (ql_cl_ not in d_xt_cache):
            l_x_, l_t_ = [], []
            for d_ in l_df_:
                l_x_ += [np.arange(len(d_), dtype=np.float32), np.array([np.nan], dtype=np.float32)]  # float32: HTML を小さくする（NaN を使うため整数にできない）
                if (hover_ == 'full'):
                    t_ = 'c: ' + d_[ql_] + ' <br> '\
                        + 'Index: ' + d_['IDX_'] + ' <br> '\
                        + 'QL: '    + d_['QL_']  + ' <br> '\
                        + 'QN: '    + d_['QN_']  + ' '
                else:
                    t_ = d_['IDX_']
                l_t_ += [t_.to_numpy(dtype=object), np.array([''], dtype=object)]
            ##:for
            d_xt_cache[ql_cl_] = (np.concatenate(l_x_[:-1]), np.concatenate(l_t_[:-1]))
        return d_xt_cache[ql_cl_]
    ##:def
    
    def def_trace(ql_cl_, l_df_, var_, t_cl_):
        ## 同じ変数・カテゴリの値の波形を1つのトレースにまとめる（波形の間は NaN で線を切る）
        x_, text_ = _wave_x_text(ql_cl_, l_df_, t_cl_[0])
        l_y_ = []
        for d_ in l_df_: l_y_ += [d_[var_].to_numpy(dtype=float, na_value=np.nan), np.array([np.nan])]
        y_ = np.concatenate(l_y_[:-1])
        
        width_ = 1.5 ##if (var_==tar_) else 1.5
        msize_ = 5.5 ##if (var_==tar_) else 8.5
        
        if (hover_ == 'full'): hovertemplate_ = ' Value: x: %{x},  y: %{y},  ' + '%{hovertext}'
        else:                  hovertemplate_ = ' Index: %{hovertext} <br> x: %{x},  y: %{y}'  # simple: 1行目にインデックス、2行目に x・y の値
        
        trace_ = go.Scattergl(####go.Scatter(
            name='{}'.format(var_)
          , x=x_
          , y=y_
          , mode='lines' #### markers+lines
          , line={"color": t_cl_[1], "width": width_}
          , marker={"size": msize_, "symbol": "circle-open-dot"}
          , hovertemplate=hovertemplate_
          , hovertext=text_
          , hoverlabel={"font": {"size":fontsize_base}, "namelength": 0, "bgcolor": t_cl_[1]}
        )
        return trace_
    ##:def
    
    d_l_viz  = {}
    for qn_, ql_ in itr.product(l_col_qn, l_col_ql):
        qn_ql_ = qn_+'_'+ql_
        d_l_viz[qn_ql_] = [(qn_,ql_)==t[:2] for t in l_qn_ql_cl_]
        
        for cl_ in d_ql_cl[ql_]:
            qn_ql_cl_ = qn_+'_'+ql_+'_'+ cl_
            d_l_viz[qn_ql_cl_] = [(qn_,ql_,cl_)==t[:3] for t in l_qn_ql_cl_]
        ##:for
    ##:for
    #for k, v in d_l_viz.items(): print(k, len([s for s in v if (s)]))##
    
    c_scale_qual = px.colors.qualitative.D3 # D3 Plotly Vivid Dark2 Set2 Dark24 Bold
    c_scale_seq  = px.colors.sequential.Rainbow #
    
    l_traces = []
    for qn_, ql_ in itr.product(l_col_qn, l_col_ql):
        qn_ql_ = qn_+'_'+ql_
        
        for i_cl_ in range(len(d_ql_cl[ql_])):
            cl_    = d_ql_cl[ql_][i_cl_]
            n_cl_  = len(d_ql_cl[ql_])
            qn_ql_cl_ = qn_+'_'+ql_+'_'+cl_
            ql_cl_    = ql_+'_'+cl_
            if (n_cl_ <= len(c_scale_qual)): cl_color = c_scale_qual[i_cl_]
            else: cl_color = c_scale_seq[int((i_cl_/n_cl_)*(len(c_scale_seq)-1))]
            
            if (0 < len(d_ql_cl_wvdf[ql_cl_])): l_traces.append(def_trace(ql_cl_, d_ql_cl_wvdf[ql_cl_], qn_, (ql_, cl_color)))
        ##:for
    ##:for
    
    #### STEPS of SLIDERS
    print("_____ def steps of sliders _____")
    ## y の範囲・統計は、変数・カテゴリの値ごとに1回だけ計算する（ステップごとに計算しない）
    df_wv_ = df[df['WVID'] != -1]
    d_y_range = {}
    for qn_ in l_col_qn:
        y_min_ = df_wv_[qn_].min()
        y_max_ = df_wv_[qn_].max()
        y_rng_ = abs(y_max_ - y_min_)
        d_y_range[qn_] = [int(y_min_ - y_rng_*0.05), int(y_max_ + y_rng_*0.15)]
    ##:for
    d_stat_cache = {}
    
    def def_step(qn_, l_ql_, set_cl_):
        step_ = []
        l_ = ql_to_v_cl if (ql_to_v_cl_is) else l_ql_
        
        for ql_ in l_:
            if not(set_cl_):
                l_ql_v_ = ['']
                class_ = ['"{}"'.format(cl_) for cl_ in d_ql_cl[ql_]]
                anno_text_ = ' {} ({}): {} '.format(ql_, len(class_), " / ".join(class_))
            else:
                l_ql_v_ = d_ql_cl[ql_]
            ##:if not(set_cl_)
            
            for cl_ in l_ql_v_:
                if (cl_ not in d_ql_cl[ql_]):
                    ql_cl_    = ql_
                    sl_label  = ql_[:8]
                else:
                    ql_cl_    = ql_+'_'+cl_
                    sl_label  = ql_[:2]+'_'+str(cl_)[:2]
                ##:if
                qn_ql_cl_ = qn_+'_'+ql_cl_
                
                if (set_cl_):
                    if (0 < len(d_ql_cl_wvdf[ql_cl_])):
                        if ((qn_, ql_cl_) not in d_stat_cache):
                            srs_  = pd.concat([d_[qn_] for d_ in d_ql_cl_wvdf[ql_cl_]])
                            d_stat_cache[(qn_, ql_cl_)] = ['{}  {:>6.2f}'.format(s[0], s[1]) for s in [
                                ('avr', srs_.mean()),
                                ('std', srs_.std()),
                                ('min', srs_.min()),
                                ('25%', srs_.quantile(0.25)),
                                ('med', srs_.median()),
                                ('75%', srs_.quantile(0.75)),
                                ('max', srs_.max())]
                            ]
                        stat_ = d_stat_cache[(qn_, ql_cl_)]
                        anno_text_ = ' {}  "{}" <br>  {} '.format(ql_, cl_, " <br>  ".join(stat_))
                    else:
                        anno_text_ = ' {}  "{}" '.format(ql_, cl_)
                    ##:if (0<len(srs_))
                ##:if (set_cl_)
                
                y_range_ = d_y_range[qn_]
                
                step_.append({
                  'label' : sl_label
                , 'method': 'update'
                , 'args': [
                    {'visible': d_l_viz[qn_ql_cl_]}
                  , {'xaxis': {'title': ''}
                    , 'yaxis.range': y_range_
                    , 'annotations': [{
                        'text': anno_text_
                      , 'x': 0.995, 'xanchor': 'right', 'xref': 'paper'
                      , 'y': yaxis_domain[1]-0.015, 'yanchor': 'top', 'yref': 'paper'
                      , 'align': "left"
                      , 'bgcolor': 'None', 'bordercolor': 'royalblue'
                      , 'borderpad': {'l': 15, 'r': 15, 't': 2, 'b': 10}
                      , 'font': {"color": 'royalblue'}
                      , 'showarrow': False
                      }]
                    }
                  , {'title': ql_+'_'+cl_}
                  ]
                })
            ##:for cl_
        ##:for ql_
        return step_
    ##:def
    
    d_steps = {}
    for qn_, ql_ in itr.product(l_col_qn, l_col_ql):
        d_steps['_'.join([qn_, ql_, '__'])] = def_step(qn_, l_col_ql[:2], False)
        d_steps['_'.join([qn_, ql_, 'CL'])] = def_step(qn_, l_col_ql[:2], True)
    ##:for qn_, ql_
    
    #### SLIDERS
    print("_____ def sliders _____")
    def def_slider(sl1_step_, sl2_step_, l_loc_):
        slider_ = [
        { 'steps': sl1_step_
        , 'x': l_loc_[0][0], 'xanchor': 'left'
        , 'y': l_loc_[0][1], 'yanchor': 'top'
        , 'len': l_loc_[0][2] if (5<=len(sl1_step_)) else 0.1*len(sl1_step_)
        , 'minorticklen': fontsize_base*0.5
        , 'active': 0
        , 'currentvalue': {"visible": False}
        , 'bgcolor': "blue"
        , 'activebgcolor': "snow"
        , 'borderwidth': 2.5
        , 'transition': go.layout.slider.Transition(duration=trans_ms_)
        },
        { 'steps': sl2_step_
        , 'x': l_loc_[1][0], 'xanchor': 'left'
        , 'y': l_loc_[1][1], 'yanchor': 'top'
        , 'len': l_loc_[1][2] if (5<=len(sl2_step_)) else 0.1*len(sl2_step_)
        , 'minorticklen': fontsize_base*0.5
        , 'active': 0
        , 'currentvalue': {"visible": False}
        , 'bgcolor':"blue"
        , 'activebgcolor':"snow"
        , 'borderwidth': 2.5
        , 'transition': go.layout.slider.Transition(duration=trans_ms_)
        }
        ]
        return slider_
    ##:def
    
    d_sliders = {}
    for c1_ in l_col_qn:
        for c2_ in l_col_ql:
            d_sliders[c1_+'_'+c2_] = def_slider(
              d_steps['_'.join([c1_, c2_, '__'])]
            , d_steps['_'.join([c1_, c2_, 'CL'])]
            , l_t_slider_loc_
            )
        ##:for c2_
    ##:for c1_
    
    #### BUTTONS
    print("_____ def buttons _____")
    def def_button(qn_, l_viz_, l_sl_):
        y_lbl = qn_.replace('_lb','')
        if (y_lbl==tar_): y_lbl = '* ' + y_lbl
        
        button_ = {
          'name' : '{0}'.format(qn_)
        , 'label': '  {0}      '.format(y_lbl)
        , 'method': 'update'
        , 'args': [
            { 'visible': l_viz_}
          , { 'title': title_text
            , 'xaxis': {'title': ''}
            , 'yaxis': {'title': '', 'domain': yaxis_domain}
            , 'sliders': d_sliders[qn_ql_]
            }
          ]
        }
        return button_
    ##:def
    
    l_buttons = []
    for qn_, ql_ in itr.product(l_col_qn, l_col_ql[0:1]):
        qn_ql_ = qn_+'_'+ql_
        l_buttons.append(def_button(qn_, d_l_viz[qn_ql_], d_sliders[qn_ql_]))
    ##:for qn_, ql_
    
    #### LAYOUT
    if (is_mobile): template_ = 'plotly'##['ggplot2', 'seaborn', 'simple_white', 'plotly', 'plotly_white', 'plotly_dark', 'presentation', 'xgridoff', 'ygridoff', 'gridon', 'none'][int(dt.datetime.now().strftime('%S'))//11]#### テンプレートをランダムで変化
    else: template_ = 'plotly'
    
    qn_ql_ = l_col_qn[0]+'_'+l_col_ql[0]
    layout = go.Layout(
        template=template_
    ,   title=dict(
            text=template_
        ,   x=0.015, y=0.985
        ,   xanchor='left', yanchor='top')
    ,   xaxis=dict(title='', domain=[0.00, 1.0])
    ,   yaxis=dict(title=l_col_qn[0], domain=yaxis_domain)
    ,   font=dict(size=fontsize_base*0.75)
    ,   sliders=d_sliders[qn_ql_]
    ,   updatemenus=[dict(
            buttons=l_buttons
        ,   x=0.0, xanchor='left'
        ,   y=button_loc_y,   yanchor='top'
        ,   direction=button_direc
        ,   active=-1
        ,   showactive=True)]
    ,   showlegend=False
    )
    
    ## プロットを作成（開いた直後は最初のボタンの状態にする）
    _set_visible(l_traces, d_l_viz[qn_ql_])
    fig_ = go.Figure(dict(data=l_traces, layout=layout))
    
    #print("fig.data"  , fig_.data  ,'\n')##
    #print("fig.layout", fig_.layout,'\n')##
    #print("fig.frames", fig_.frames,'\n')##
    
    print()
    print(dt.datetime.now())
    print("_______________",'\n')
    return fig_
##:def
########################################

########################################
## 単体テスト（load_pp/wine.py のデータで HTML を出力する）
## Mod: 2026.11.04    By: IWATA, Y.'s Agent AI（AnalyzeFunctions* に依存しない形に置き換え）
if (__name__ == "__main__"):
    import sys
    from pathlib import Path
    sys_dir = Path(__file__).resolve().parent.parent
    if str(sys_dir) not in sys.path: sys.path.insert(0, str(sys_dir))
    from load_pp import wine
    
    df, col_def = wine.load_data()
    l_def = [col_def[k] for k in sorted(col_def.keys(), key=int)]
    Ql  = [v[0] for v in l_def if (v[2]=="categorical")]
    Qn  = [v[0] for v in l_def if (v[2]=="numeric")]
    tar = [v[0] for v in l_def if (v[3]=="objective")][0]
    
    OUTDIR = os.path.join(str(sys_dir), "output", "test_vz_ui", "")
    os.makedirs(OUTDIR, exist_ok=True)
    
    for name_, func_ in [("Dist", gen_interact_dist), ("Scatter", gen_interact_scatter), ("Line", gen_interact_linechart)]:
        fig = func_(df.copy(), Ql, Qn, tar, {"title": "Wine"})
        plotly.offline.plot(fig, auto_open=False, filename=OUTDIR+"Wine_"+name_+".html")
        print(name_, type(fig).__name__, len(fig.data))
    ##:for
##:if
########################################
